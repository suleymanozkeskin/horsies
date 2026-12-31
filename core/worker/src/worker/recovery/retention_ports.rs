//! The reaper retention, on PostgreSQL 18.2: the maintenance pass registers
//! nothing of its own and opens the leaves of the declared periods, keeps a
//! leaf inside its period and drops it past it, and a finished row lands in
//! the leaf of its class.
//!
//! These are the cases of the retention tests of the earlier release,
//! written on the partitioned fact tables and the test clock: the unit that
//! the earlier release tested as a daily leaf is a range of `leaf_days` of
//! its class; the unit that it tested as a worker state sweep is in
//! `owner_gone::tests`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::worker::recovery::{
    run_reaper_pass, ReaperPassContext, ReaperPassMemory, ReaperPassOptions, ReaperRelayInputs,
    TaskEndDeadWorkerReleaser,
};
use perennial_core_model::core::declarations::ClusterSettingsDeclaration;
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::partition_maintenance::run_partition_maintenance_pass;
use perennial_core_store::broker::registries::{
    register_worker, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE, TEST_DEATH_SPAN,
    TEST_SETTLE_SPAN,
};
use perennial_core_store::history::commands::{
    AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions,
};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;

/// One day on the test clock.
const DAY: Duration = Duration::from_secs(86_400);

/// A registration that declares no class, queue, task or workflow.
fn declaring_nothing() -> RegistrationRequest {
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: 1,
            hostname: "retention-host".to_owned(),
            process_name: "declares-nothing".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![],
        error_codes: vec![],
        queues: vec![],
        run_limits: vec![],
        tasks: vec![],
        workflows: vec![],
        workflow_versions: vec![],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 14,
            request_record_days: 10,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

async fn maintenance_pass(
    fx: &TaskSendFixture,
) -> perennial_core_store::history::outcomes::MaintenancePassReport {
    run_partition_maintenance_pass(
        &fx.core,
        StatementLog::Off,
        &CoverageOptions::default(),
        &CloseOptions::default(),
        &DropOptions::default(),
        &AnalyzeOptions::default(),
    )
    .await
    .expect("a maintenance pass")
}

async fn relation_exists(fx: &TaskSendFixture, relation: &str) -> bool {
    sql::query_scalar("SELECT to_regclass('perennial.' || $1) IS NOT NULL")
        .bind(relation)
        .fetch_one(&fx.pool)
        .await
        .expect("read the relation")
}

/// The leaf of `table` that holds `id` of class `class`: the relation name of
/// its row, read from the row's `tableoid`.
async fn leaf_of_row(fx: &TaskSendFixture, table: &str, id_column: &str, id: Uuid) -> String {
    let sql =
        format!("SELECT tableoid::regclass::text FROM perennial.{table} WHERE {id_column} = $1");
    sql::query_scalar::<String>(&sql)
        .bind(id)
        .fetch_one(&fx.pool)
        .await
        .expect("read the leaf of a row")
}

/// The pass keeps the leaf of a closed range inside its period and drops it
/// past the period.
#[tokio::test]
async fn the_pass_keeps_a_leaf_inside_its_period_and_drops_it_past_it() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let first_leaf: String = sql::query_scalar(
        "SELECT c.relname::text FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'perennial' AND c.relname LIKE $1 ORDER BY c.relname LIMIT 1",
    )
    .bind(format!("perennial\\_task\\_runs\\_c{class}\\_%"))
    .fetch_one(&fx.pool)
    .await
    .expect("the oldest leaf of the class");

    fx.advance_clock(2 * DAY).await;
    let closing = maintenance_pass(&fx).await;
    assert!(
        closing.close.expect_done().closed_count() >= 1,
        "{closing:?}"
    );
    assert!(
        relation_exists(&fx, &first_leaf).await,
        "closed, inside its period"
    );

    fx.advance_clock(12 * DAY).await;
    let inside = maintenance_pass(&fx).await;
    assert!(
        inside.drop.expect_done().fact_outcomes.is_empty(),
        "{inside:?}"
    );
    assert!(
        relation_exists(&fx, &first_leaf).await,
        "still inside its period"
    );

    fx.advance_clock(3 * DAY).await;
    let past = maintenance_pass(&fx).await;
    assert!(
        !past.drop.expect_done().fact_outcomes.is_empty(),
        "{past:?}"
    );
    assert!(!relation_exists(&fx, &first_leaf).await, "past its period");
}

/// The coverage pass opens the leaves of every declared period and makes no
/// class of its own.
#[tokio::test]
async fn the_pass_opens_the_leaves_of_the_declared_periods() {
    let fx = TaskSendFixture::new().await;
    for class in [fx.period_14d_class, fx.period_30d_class] {
        let parent = format!("perennial_task_runs_c{class}");
        assert!(relation_exists(&fx, &parent).await, "{parent}");
        let leaves: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_partition_ranges WHERE retention_class_id = $1",
        )
        .bind(class)
        .fetch_one(&fx.pool)
        .await
        .expect("count the ranges");
        assert_eq!(leaves, 4, "today and three leaves ahead of class {class}");
    }
    let declared: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_retention_classes")
            .fetch_one(&fx.pool)
            .await
            .expect("count the classes");
    assert_eq!(declared, 3, "the 14 day, the 30 day and the forever class");
}

/// A registration that declares nothing registers no class.
#[tokio::test]
async fn declaring_nothing_registers_nothing_extra() {
    let database = perennial_core_store::test_support::installed_database().await;
    let mut client = database.connect().await;
    let _ids = register_worker(&mut client, &declaring_nothing())
        .await
        .expect("register the worker");
    let classes: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_retention_classes",
            &[],
        )
        .await
        .expect("count the classes")
        .get(0);
    assert_eq!(classes, 0);
    database.drop().await;
}

/// A finished row lands in the leaf of its class: the leaf of its range for a
/// period class, the one leaf of the class partition for the forever class.
#[tokio::test]
async fn a_finished_row_lands_in_the_leaf_of_its_class() {
    let fx = TaskSendFixture::new().await;
    for class in [fx.period_14d_class, fx.forever_class] {
        let item = TaskSendItem::new("plain_task", class, br#"{"n":1}"#.to_vec());
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let id = match send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("send")
        .item
        {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };
        fx.end_task_run_completed(id, class).await;

        let leaf = leaf_of_row(&fx, "perennial_task_run_ends", "task_run_id", id).await;
        let want = if class == fx.forever_class {
            format!("perennial.perennial_task_run_ends_c{class}")
        } else {
            let day = fx.db_now().await.format("%Y%m%d").to_string();
            format!("perennial.perennial_task_run_ends_c{class}_{day}")
        };
        assert_eq!(leaf, want, "class {class}");
    }
}

/// Sends one task run of the 14 day class under `once` and returns its id.
async fn send_keyed(fx: &TaskSendFixture, once: SendOnce) -> Uuid {
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, br#"{"n":1}"#.to_vec());
    item.once = Some(once);
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send")
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// One full reaper pass with its default options.
async fn full_reaper_pass(fx: &TaskSendFixture) {
    let releaser = TaskEndDeadWorkerReleaser::new(
        perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(fx.pool.url()),
    );
    let _report = run_reaper_pass(
        ReaperPassContext {
            main_pool: &fx.core,
            session_pool: &fx.core,
            log: StatementLog::Off,
            self_worker_id: Some(fx.ids.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop: &CancellationToken::new(),
        },
        &mut ReaperPassMemory::new(),
        Instant::now(),
        &ReaperPassOptions::default(),
    )
    .await
    .expect_no_failed_step();
}

/// Moves the end of the keep window of the key of the ended run `run` to
/// `days` ago.
async fn window_ended(fx: &TaskSendFixture, run: Uuid, days: i32) {
    let moved = sql::query(
        "UPDATE perennial.perennial_idempotency_keys \
         SET expires_at = perennial.perennial_now() - make_interval(days => $2) \
         WHERE subject_id = $1 AND state = 2",
    )
    .bind(run)
    .bind(days)
    .execute(&fx.pool)
    .await
    .expect("move the end of the window")
    .rows_affected();
    assert_eq!(moved, 1);
}

/// The pass deletes a key row whose window ended longer ago than the window of
/// the request records, which the fixture declares as seven days. A key whose
/// window ended six days ago, a key inside its window, a key kept forever and
/// the key of an open run stay.
#[tokio::test]
async fn the_pass_deletes_only_the_key_rows_past_their_window() {
    let fx = TaskSendFixture::new().await;
    let keyed = |name: &str| SendOnce::new(name, 86_400).expect("a one day key");
    let past = send_keyed(&fx, keyed("past")).await;
    let read_by_repeats = send_keyed(&fx, keyed("read by repeats")).await;
    let inside = send_keyed(&fx, keyed("inside")).await;
    let forever = send_keyed(&fx, SendOnce::forever("forever").expect("a forever key")).await;
    let open = send_keyed(&fx, keyed("open")).await;
    for ended in [past, read_by_repeats, inside, forever] {
        fx.end_task_run_completed(ended, fx.period_14d_class).await;
    }
    window_ended(&fx, past, 8).await;
    window_ended(&fx, read_by_repeats, 6).await;

    full_reaper_pass(&fx).await;

    let mut left: Vec<Uuid> =
        sql::query_scalar("SELECT subject_id FROM perennial.perennial_idempotency_keys")
            .fetch_all(&fx.pool)
            .await
            .expect("read the key rows");
    left.sort();
    let mut kept = vec![read_by_repeats, inside, forever, open];
    kept.sort();
    assert_eq!(left, kept, "the key row of {past} is past its window");
}
