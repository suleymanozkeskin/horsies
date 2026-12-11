//! Shared PostgreSQL 18.2 integration test fixture for task sends, batches,
//! run limits, deadline/lease passes, and `app.repeat` recovery.

use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{
    register_worker, ClusterSettingsDeclaration, ExecutionMode, QueueDeclaration, RegisteredIds,
    RegistrationRequest, RetentionClassDeclaration, RetentionFamily, RetentionKind,
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, TaskDeclaration,
    TaskKind, TaskOptionsSpec, WorkerIdentity,
};
use crate::core::history::commands::CoverageOptions;
use crate::db::CorePool;
use crate::test_support::sql::{self, TestPool};

/// Replaces `horsies_now()` and `horsies_clock_timestamp()` with the server
/// clock plus a forward offset, which `horsies_test_clock_advance(interval)`
/// moves. Install it before the first statement that reads the clock.
pub(crate) const INSTALL_TEST_CLOCK_SQL: &str = "\
CREATE TABLE horsies.horsies_test_clock ( \
    only_row boolean NOT NULL, \
    offset_by interval NOT NULL, \
    CONSTRAINT horsies_test_clock_pkey PRIMARY KEY (only_row), \
    CONSTRAINT horsies_test_clock_one_row CHECK (only_row), \
    CONSTRAINT horsies_test_clock_forward CHECK (offset_by >= interval '0') \
); \
INSERT INTO horsies.horsies_test_clock (only_row, offset_by) VALUES (true, interval '0'); \
CREATE OR REPLACE FUNCTION horsies.horsies_now() RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE \
    AS 'SELECT now() + (SELECT offset_by FROM horsies.horsies_test_clock)'; \
CREATE OR REPLACE FUNCTION horsies.horsies_clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE PARALLEL SAFE \
    AS 'SELECT clock_timestamp() + (SELECT offset_by FROM horsies.horsies_test_clock)'; \
CREATE FUNCTION horsies.horsies_test_clock_advance(p_by interval) RETURNS timestamptz LANGUAGE sql AS $$ \
    UPDATE horsies.horsies_test_clock SET offset_by = offset_by + p_by WHERE only_row RETURNING now() + offset_by \
$$;";

pub(crate) struct TaskSendFixture {
    pub(crate) pool: TestPool,
    pub(crate) core: CorePool,
    pub(crate) ids: RegisteredIds,
    pub(crate) period_14d_class: i16,
    pub(crate) period_30d_class: i16,
    pub(crate) forever_class: i16,
}

impl TaskSendFixture {
    pub(crate) async fn new() -> Self {
        let pool = crate::test_support::migrated_pool().await;
        let core = session_core_pool_for_test_url(pool.url(), 6);

        let mut client = crate::test_support::connect(pool.url()).await;
        client
            .batch_execute(INSTALL_TEST_CLOCK_SQL)
            .await
            .expect("install test clock");

        let class_14d = RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 14 },
        };
        let class_30d = RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 30 },
        };
        let class_forever = RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Forever,
        };

        let req = RegistrationRequest {
            worker: WorkerIdentity {
                pid: 9001,
                hostname: "test-worker-host".to_owned(),
                process_name: "task-send-fixture".to_owned(),
                capabilities: vec![1, 2, 3],
            },
            prefetch_buffer: 0,
            retention_classes: vec![class_14d, class_30d, class_forever],
            error_codes: vec![
                "TASK_CANCELLED".to_owned(),
                "CANCELLED_BY_RUN".to_owned(),
                "REFUSED_BY_RUN_LIMIT".to_owned(),
                "DEADLINE_PASSED_BEFORE_ATTEMPT".to_owned(),
                "DEADLINE_PASSED_WHILE_QUEUE_PAUSED".to_owned(),
                "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE".to_owned(),
                "DECLARED_FAILURE".to_owned(),
            ],
            queues: vec![
                QueueDeclaration {
                    name: "default".to_owned(),
                    priority: 50,
                    permit_limit: None,
                    stripe_count: None,
                },
                QueueDeclaration {
                    name: "secondary".to_owned(),
                    priority: 20,
                    permit_limit: None,
                    stripe_count: None,
                },
                QueueDeclaration {
                    name: "capped".to_owned(),
                    priority: 30,
                    permit_limit: Some(4),
                    stripe_count: Some(2),
                },
            ],
            run_limits: vec![
                RunLimitDeclaration {
                    name: "wait_whole".to_owned(),
                    initial_max_open: 2,
                    place_reuse_after: None,
                    when_full: RunLimitWhenFull::Wait,
                },
                RunLimitDeclaration {
                    name: "refuse_whole".to_owned(),
                    initial_max_open: 1,
                    place_reuse_after: None,
                    when_full: RunLimitWhenFull::Refuse,
                },
                RunLimitDeclaration {
                    name: "wait_reuse".to_owned(),
                    initial_max_open: 1,
                    place_reuse_after: Some(Duration::from_secs(60)),
                    when_full: RunLimitWhenFull::Wait,
                },
                RunLimitDeclaration {
                    name: "refuse_reuse".to_owned(),
                    initial_max_open: 1,
                    place_reuse_after: Some(Duration::from_secs(60)),
                    when_full: RunLimitWhenFull::Refuse,
                },
                RunLimitDeclaration {
                    name: "wait_per_field".to_owned(),
                    initial_max_open: 1,
                    place_reuse_after: None,
                    when_full: RunLimitWhenFull::Wait,
                },
                RunLimitDeclaration {
                    name: "wait_delayed".to_owned(),
                    initial_max_open: 1,
                    place_reuse_after: None,
                    when_full: RunLimitWhenFull::Wait,
                },
                RunLimitDeclaration {
                    name: "refuse_delayed".to_owned(),
                    initial_max_open: 1,
                    place_reuse_after: None,
                    when_full: RunLimitWhenFull::Refuse,
                },
            ],
            tasks: vec![
                task_decl("plain_task", "default", ExecutionMode::Isolated, None),
                task_decl("shared_task", "default", ExecutionMode::SharedAsync, None),
                task_decl("capped_task", "capped", ExecutionMode::Isolated, None),
                task_decl(
                    "capped_limited_task",
                    "capped",
                    ExecutionMode::Isolated,
                    Some(("wait_whole", RunLimitScope::WholeLimit)),
                ),
                TaskDeclaration {
                    name: "db_step_task".to_owned(),
                    kind: TaskKind::DatabaseStep,
                    queue_name: None,
                    execution_mode: None,
                    options: TaskOptionsSpec::from_encoded(b"db-step-options".to_vec()),
                    run_limit: None,
                    published_value_names: vec![],
                },
                task_decl(
                    "wait_whole_task",
                    "default",
                    ExecutionMode::Isolated,
                    Some(("wait_whole", RunLimitScope::WholeLimit)),
                ),
                task_decl(
                    "refuse_whole_task",
                    "default",
                    ExecutionMode::Isolated,
                    Some(("refuse_whole", RunLimitScope::WholeLimit)),
                ),
                task_decl(
                    "wait_reuse_task",
                    "default",
                    ExecutionMode::Isolated,
                    Some(("wait_reuse", RunLimitScope::WholeLimit)),
                ),
                task_decl(
                    "refuse_reuse_task",
                    "default",
                    ExecutionMode::Isolated,
                    Some(("refuse_reuse", RunLimitScope::WholeLimit)),
                ),
                task_decl(
                    "wait_per_field_task",
                    "default",
                    ExecutionMode::Isolated,
                    Some(("wait_per_field", RunLimitScope::InputField)),
                ),
                task_decl(
                    "wait_delayed_task",
                    "default",
                    ExecutionMode::Isolated,
                    Some(("wait_delayed", RunLimitScope::WholeLimit)),
                ),
                task_decl(
                    "refuse_delayed_task",
                    "default",
                    ExecutionMode::Isolated,
                    Some(("refuse_delayed", RunLimitScope::WholeLimit)),
                ),
            ],
            workflows: vec![],
            workflow_versions: vec![],
            code_schedules: vec![],
            cluster_settings: ClusterSettingsDeclaration {
                stored_value_limit: 1_048_576,
                cluster_cap: None,
                cluster_cap_stripes: None,
                worker_snapshot_days: 7,
                incident_record_days: 30,
                request_record_days: 7,
                batches_at_once: 4,
            },
        };

        let ids = register_worker(&mut client, &req)
            .await
            .expect("register fixture worker");

        let _report =
            ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
                .await
                .expect("provision fixture partition coverage");

        let period_14d_class = ids.retention_classes[&class_14d];
        let period_30d_class = ids.retention_classes[&class_30d];
        let forever_class = ids.retention_classes[&class_forever];

        Self {
            pool,
            core,
            ids,
            period_14d_class,
            period_30d_class,
            forever_class,
        }
    }

    pub(crate) async fn db_now(&self) -> DateTime<Utc> {
        sql::query_scalar("SELECT horsies.horsies_now()")
            .fetch_one(&self.pool)
            .await
            .expect("read horsies_now()")
    }

    pub(crate) async fn advance_clock(&self, by: Duration) -> DateTime<Utc> {
        let micros = i64::try_from(by.as_micros()).expect("advance micros fit i64");
        sql::query_scalar(
            "SELECT horsies.horsies_test_clock_advance($1::bigint * interval '1 microsecond')",
        )
        .bind(micros)
        .fetch_one(&self.pool)
        .await
        .expect("advance test clock")
    }

    pub(crate) async fn mint_id_at_db_now(&self) -> Uuid {
        let now = self.db_now().await;
        crate::core::history::identity::uuid7::mint_task_id_at(now.timestamp_millis())
            .expect("mint UUIDv7 at db_now")
    }

    pub(crate) async fn ensure_coverage_now(&self) {
        let _report =
            ensure_partition_coverage(&self.core, StatementLog::Off, &CoverageOptions::default())
                .await
                .expect("provision partition coverage at db_now");
    }

    /// Moves a waiting (`state = 1`) attempt to begun (`state = 3`) and ends it
    /// cleanly as completed (`outcome = 1, ended_by = 1`) via `horsies_end_task_run`.
    pub(crate) async fn end_task_run_completed(
        &self,
        task_run_id: Uuid,
        retention_class_id: i16,
    ) -> DateTime<Utc> {
        let worker_id = self.ids.worker_id;
        let gen: i64 = sql::query_scalar(
            "UPDATE horsies.horsies_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('horsies.horsies_claim_generation'), \
                 claimed_at = horsies.horsies_now(), \
                 begun_at = horsies.horsies_now(), \
                 lease_until = horsies.horsies_now() + interval '60 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1 \
               AND state = 1 \
             RETURNING claim_generation",
        )
        .bind(task_run_id)
        .bind(worker_id)
        .fetch_one(&self.pool)
        .await
        .expect("transition waiting attempt to begun");

        let row = sql::query(
            "SELECT write_status, ended_at \
             FROM horsies.horsies_end_task_run( \
                 p_task_run_id => $1, \
                 p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, \
                 p_outcome => 1::smallint, \
                 p_worker_id => $3, \
                 p_claim_generation => $4, \
                 p_attempt => 1::smallint, \
                 p_ended_how => 19::smallint, \
                 p_result => '\\x007b7d'::bytea \
             )",
        )
        .bind(task_run_id)
        .bind(retention_class_id)
        .bind(worker_id)
        .bind(gen)
        .fetch_one(&self.pool)
        .await
        .expect("end task run completed");

        let status: String = row.get("write_status");
        assert_eq!(status, "APPLIED", "expected APPLIED ending {task_run_id}");
        row.get("ended_at")
    }
}

fn task_decl(
    name: &str,
    queue: &str,
    mode: ExecutionMode,
    limit: Option<(&str, RunLimitScope)>,
) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        kind: TaskKind::Queued,
        queue_name: Some(queue.to_owned()),
        execution_mode: Some(mode),
        options: TaskOptionsSpec::from_encoded(format!("opts:{name}").into_bytes()),
        run_limit: limit.map(|(limit_name, scope)| RunLimitBinding {
            limit_name: limit_name.to_owned(),
            scope,
        }),
        published_value_names: vec![],
    }
}
