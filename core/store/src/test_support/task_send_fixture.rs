//! Shared PostgreSQL 18.2 integration test fixture for task sends, batches,
//! run limits, deadline/lease passes, and `app.repeat` recovery.

use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::{
    register_worker, RegisteredIds, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use crate::history::commands::CoverageOptions;
use crate::test_support::registry_reads::defaults_of;
use crate::test_support::sql::{self, TestPool};
use crate::test_support::{PreparedDatabase, WORKERS_START_NOW_SQL};
use perennial_core_db::db::send_defaults_cache::TaskSendDefaults;
use perennial_core_db::db::CorePool;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement,
};
use perennial_core_model::core::task::execution::ExecutionMode;

/// The SQL of the test clock lives with the test runtime that owns it.
use crate::broker::test_clock::INSTALL_TEST_CLOCK_SQL;

pub struct TaskSendFixture {
    pub pool: TestPool,
    pub core: CorePool,
    pub ids: RegisteredIds,
    pub period_14d_class: i16,
    pub period_30d_class: i16,
    pub forever_class: i16,
    /// What the registry gives the sends of `plain_task`, read when the fixture was made.
    pub plain_task: TaskSendDefaults,
}

/// The database of the fixture, prepared once per process: the test clock, the
/// registered definitions and their partitions.
static PREPARED_TASK_DATABASE: PreparedDatabase<RegisteredIds> = PreparedDatabase::new();

/// The connections of [`TaskSendFixture::core`].
const CORE_POOL_CONNECTIONS: u32 = 6;

fn task_retention(kind: RetentionKind) -> RetentionClassDeclaration {
    RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind,
    }
}

async fn set_up_task_database(url: String) -> RegisteredIds {
    let mut client = crate::test_support::connect(&url).await;
    client
        .batch_execute(INSTALL_TEST_CLOCK_SQL)
        .await
        .expect("install test clock");
    let ids = register_worker(&mut client, &task_registration())
        .await
        .expect("register fixture worker");
    let core = session_core_pool_for_test_url(&url, 1);
    let _report = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("provision fixture partition coverage");
    ids
}

/// The one worker of the fixture with its definitions.
fn task_registration() -> RegistrationRequest {
    let class_14d = task_retention(RetentionKind::Period { days: 14 });
    let class_30d = task_retention(RetentionKind::Period { days: 30 });
    let class_forever = task_retention(RetentionKind::Forever);
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 9001,
            hostname: "test-worker-host".to_owned(),
            process_name: "task-send-fixture".to_owned(),
            capabilities: vec![1, 2, 3],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration: crate::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![class_14d, class_30d, class_forever],
        error_codes: perennial_core_model::catalog::engine_written_error_codes()
            .into_iter()
            .chain(["DECLARED_FAILURE"])
            .map(str::to_owned)
            .collect(),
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
                place_reuse: None,
                when_full: RunLimitWhenFull::Wait,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
            },
            RunLimitDeclaration {
                name: "refuse_whole".to_owned(),
                initial_max_open: 1,
                place_reuse: None,
                when_full: RunLimitWhenFull::Refuse,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
            },
            RunLimitDeclaration {
                name: "wait_reuse".to_owned(),
                initial_max_open: 1,
                place_reuse: Some(perennial_core_model::core::declarations::PlaceReuse::from_take(Duration::from_secs(60))),
                when_full: RunLimitWhenFull::Wait,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
            },
            RunLimitDeclaration {
                name: "refuse_reuse".to_owned(),
                initial_max_open: 1,
                place_reuse: Some(perennial_core_model::core::declarations::PlaceReuse::from_take(Duration::from_secs(60))),
                when_full: RunLimitWhenFull::Refuse,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
            },
            RunLimitDeclaration {
                name: "wait_per_field".to_owned(),
                initial_max_open: 1,
                place_reuse: None,
                when_full: RunLimitWhenFull::Wait,
                key_field: Some("tenant".to_owned()),
                scope: RunLimitScope::InputField,
            },
            RunLimitDeclaration {
                name: "wait_per_creating_run".to_owned(),
                initial_max_open: 1,
                place_reuse: None,
                when_full: RunLimitWhenFull::Wait,
                key_field: None,
                scope: RunLimitScope::CreatingRun,
            },
            RunLimitDeclaration {
                name: "wait_delayed".to_owned(),
                initial_max_open: 1,
                place_reuse: None,
                when_full: RunLimitWhenFull::Wait,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
            },
            RunLimitDeclaration {
                name: "refuse_delayed".to_owned(),
                initial_max_open: 1,
                place_reuse: None,
                when_full: RunLimitWhenFull::Refuse,
                key_field: None,
                scope: RunLimitScope::WholeLimit,
            },
        ],
        tasks: vec![
            task_decl("plain_task", "default", ExecutionMode::Isolated, None),
            TaskDeclaration {
                name: RETRYING_TASK.to_owned(),
                placement: TaskPlacement::Queued {
                    queue_name: "secondary".to_owned(),
                    execution_mode: ExecutionMode::Isolated,
                    run_limit: None,
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                options: TaskOptionsSpec::from_encoded(
                    br#"{"task_name":"retrying_task","retry_policy":{"max_retries":2,"intervals_micros":[1000000,1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["TRANSIENT"]}}"#
                        .to_vec(),
                ),
                published_value_names: vec![],
            },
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
                placement: TaskPlacement::DatabaseStep,
                options: TaskOptionsSpec::from_encoded(b"db-step-options".to_vec()),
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
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(1_048_576),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

impl TaskSendFixture {
    pub async fn new() -> Self {
        let (_database, ids) = PREPARED_TASK_DATABASE
            .database_of_this_test(set_up_task_database)
            .await;
        let pool = crate::test_support::migrated_pool().await;
        let core = session_core_pool_for_test_url(pool.url(), CORE_POOL_CONNECTIONS);
        sql::raw_sql(WORKERS_START_NOW_SQL)
            .execute(&pool)
            .await
            .expect("the worker starts now");

        let period_14d_class =
            ids.retention_classes[&task_retention(RetentionKind::Period { days: 14 })];
        let period_30d_class =
            ids.retention_classes[&task_retention(RetentionKind::Period { days: 30 })];
        let forever_class = ids.retention_classes[&task_retention(RetentionKind::Forever)];
        let plain_task = defaults_of(&pool, "plain_task").await;

        Self {
            pool,
            core,
            ids,
            period_14d_class,
            period_30d_class,
            forever_class,
            plain_task,
        }
    }

    pub async fn db_now(&self) -> DateTime<Utc> {
        sql::query_scalar("SELECT perennial.perennial_now()")
            .fetch_one(&self.pool)
            .await
            .expect("read perennial_now()")
    }

    pub async fn advance_clock(&self, by: Duration) -> DateTime<Utc> {
        let micros = i64::try_from(by.as_micros()).expect("advance micros fit i64");
        sql::query_scalar(
            "SELECT perennial.perennial_test_clock_advance($1::bigint * interval '1 microsecond')",
        )
        .bind(micros)
        .fetch_one(&self.pool)
        .await
        .expect("advance test clock")
    }

    pub async fn mint_id_at_db_now(&self) -> Uuid {
        let now = self.db_now().await;
        crate::history::identity::uuid7::mint_task_id_at(now.timestamp_millis())
            .expect("mint UUIDv7 at db_now")
    }

    pub async fn ensure_coverage_now(&self) {
        let _report =
            ensure_partition_coverage(&self.core, StatementLog::Off, &CoverageOptions::default())
                .await
                .expect("provision partition coverage at db_now");
    }

    /// Moves a waiting (`state = 1`) attempt to begun (`state = 3`) and ends it
    /// cleanly as completed (`outcome = 1, ended_by = 1`) via `perennial_end_task_run`.
    pub async fn end_task_run_completed(
        &self,
        task_run_id: Uuid,
        retention_class_id: i16,
    ) -> DateTime<Utc> {
        let worker_id = self.ids.worker_id;
        let gen: i64 = sql::query_scalar(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', \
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
             FROM perennial.perennial_end_task_run( \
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

/// A task that retries twice (three attempts), on the queue `secondary`
/// (priority 20).
pub const RETRYING_TASK: &str = "retrying_task";

fn task_decl(
    name: &str,
    queue: &str,
    mode: ExecutionMode,
    limit: Option<(&str, RunLimitScope)>,
) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: queue.to_owned(),
            execution_mode: mode,
            run_limit: limit.map(|(limit_name, scope)| RunLimitBinding {
                limit_name: limit_name.to_owned(),
                scope,
            }),
            retention: Some(RetentionKind::Period { days: 14 }),
        },
        options: TaskOptionsSpec::from_encoded(
            format!(r#"{{"retry_policy":null,"fixture":"{name}"}}"#).into_bytes(),
        ),
        published_value_names: vec![],
    }
}
