//! PostgreSQL 18.2 integration tests for partition coverage, range admission,
//! zero-wait tried-lock close, concurrent detach/finalize drop, feed leaf
//! lifecycle, and 32-page open-leaf analysis.

use std::future::Future;
use std::time::{Duration, Instant};

use chrono::{Duration as ChronoDuration, NaiveDate, Utc};
use uuid::Uuid;

use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url;
use crate::history::commands::{AnalyzeOptions, CloseOptions, CoverageOptions, DropOptions};
use crate::history::ddl::classes::class_partition_name;
use crate::history::ddl::runtime_names::period_leaf_name;
use crate::history::maintenance::coverage::LEAF_CREATE_LOCK_STEPS;
use crate::history::names::{ALL_FACT_TABLES, TASK_FACT_TABLES, WORKFLOW_FACT_TABLES};
use crate::history::outcomes::{
    FeedLeafDropOutcome, PartitionSubStep, PartitionUnit, RangeAbsenceReason, RangeCloseOutcome,
    RangeDropOutcome, RangeState,
};
use crate::history::periods::{
    aligned_range_for_date, aligned_ranges_ahead, boundary_uuid, boundary_uuid_from_millis,
    uuid_timestamp_millis,
};
use crate::test_support::partitions::{
    covered_feed_leaf, covered_task_range, covered_workflow_range, CoveredFeedLeaf,
    CoveredTaskRange, CoveredWorkflowRange,
};
use crate::test_support::sql::{self, TestPool};
use perennial_core_db::db::{CheckoutClass, IsolationLevel, PartitionDdl};

async fn register_period_class(
    pool: &TestPool,
    class_id: i16,
    family: i16,
    period_days: i16,
    leaf_days: i16,
) {
    sql::query(
        "INSERT INTO perennial.perennial_retention_classes \
             (retention_class_id, family, kind, period_days, leaf_days) \
         VALUES ($1, $2, 1, $3, $4)",
    )
    .bind(class_id)
    .bind(family)
    .bind(period_days)
    .bind(leaf_days)
    .execute(pool)
    .await
    .expect("register period retention class");
}

async fn register_forever_class(pool: &TestPool, class_id: i16, family: i16) {
    sql::query(
        "INSERT INTO perennial.perennial_retention_classes \
             (retention_class_id, family, kind, period_days, leaf_days) \
         VALUES ($1, $2, 2, NULL, NULL)",
    )
    .bind(class_id)
    .bind(family)
    .execute(pool)
    .await
    .expect("register forever retention class");
}

async fn db_today_utc(pool: &TestPool) -> NaiveDate {
    let text: String = sql::query_scalar(
        "SELECT to_char((perennial.perennial_now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD')",
    )
    .fetch_one(pool)
    .await
    .expect("read DB UTC date");
    NaiveDate::parse_from_str(&text, "%Y-%m-%d").expect("parse DB UTC date")
}

async fn reloptions_of(pool: &TestPool, relname: &str) -> Vec<String> {
    let options: Option<Vec<String>> = sql::query_scalar(
        "SELECT c.reloptions::text[] \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'perennial' AND c.relname = $1",
    )
    .bind(relname)
    .fetch_one(pool)
    .await
    .expect("read pg_class.reloptions");
    options.unwrap_or_default()
}

/// The CHECKs of `perennial.<relname>` that are its own: not those that a
/// partition has from its parent.
async fn own_check_count(pool: &TestPool, relname: &str) -> i64 {
    sql::query_scalar(
        "SELECT count(*) \
         FROM pg_constraint con \
         JOIN pg_class c ON c.oid = con.conrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'perennial' \
           AND c.relname = $1 \
           AND con.contype = 'c' \
           AND con.conislocal",
    )
    .bind(relname)
    .fetch_one(pool)
    .await
    .expect("count the own CHECKs of the relation")
}

/// The partition bound of `perennial.<relname>`, as PostgreSQL prints it.
async fn partition_bound_of(pool: &TestPool, relname: &str) -> String {
    sql::query_scalar(
        "SELECT pg_get_expr(c.relpartbound, c.oid) \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'perennial' AND c.relname = $1",
    )
    .bind(relname)
    .fetch_one(pool)
    .await
    .expect("read the partition bound of the relation")
}

fn uuid_in_range(lower_id: Uuid, offset_ms: u64) -> Uuid {
    let base = u64::try_from(uuid_timestamp_millis(lower_id)).expect("non-negative timestamp");
    boundary_uuid_from_millis(base + offset_ms)
}

async fn relation_exists(pool: &TestPool, relname: &str) -> bool {
    sql::query_scalar("SELECT to_regclass('perennial.' || $1) IS NOT NULL")
        .bind(relname)
        .fetch_one(pool)
        .await
        .expect("check to_regclass")
}

async fn insert_task_run(
    client: &tokio_postgres::Client,
    covered: &CoveredTaskRange,
    task_run_id: Uuid,
) {
    let _inserted = try_insert_task_run(client, covered, task_run_id)
        .await
        .expect("insert task run into covered task range");
}

/// Tries to write the task run `task_run_id` of the class of `covered` into the
/// table of the task runs. Gives the count of the written rows, or the refusal
/// of the server.
async fn try_insert_task_run(
    client: &tokio_postgres::Client,
    covered: &CoveredTaskRange,
    task_run_id: Uuid,
) -> Result<u64, tokio_postgres::Error> {
    client
        .execute(
            "INSERT INTO perennial.perennial_task_runs \
                 (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
                  key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, \
                  trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, \
                  step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, skipped_before, \
                  priority, max_attempts, retention_class_id, origin, hook_index, fired_by, \
                  deadline_scope, invocation, input, trace_carrier, key_text) \
             VALUES \
                 ($1, NULL, NULL, NULL, $1, \
                  NULL, NULL, NULL, NULL, \
                  NULL, perennial.perennial_now(), perennial.perennial_now(), NULL, 1, 1, 1, \
                  NULL, NULL, NULL, NULL, NULL, \
                  50, 3, $2, 1, NULL, NULL, \
                  NULL, 1, '\\x00'::bytea, NULL, NULL)",
            &[&task_run_id, &covered.retention_class_id],
        )
        .await
}

/// The leaf of the task runs of retention class 1 for the day 2001-01-01, which
/// the test of the leaf bounds covers
/// ([`a_row_outside_its_range_is_refused_by_the_leaf_and_by_the_table`]). The day
/// is fixed, so the name of the leaf is a constant: the scan of the partition
/// seeds (`tests/partition_seed_guard.rs`) then reads the statement that names
/// the leaf, and asks for its guard.
const TASK_RUNS_LEAF_OF_THE_BOUND_TEST: &str = "perennial_task_runs_c1_20010101";

/// An instant of the day of [`TASK_RUNS_LEAF_OF_THE_BOUND_TEST`].
fn noon_of_the_bound_test_day() -> chrono::DateTime<Utc> {
    NaiveDate::from_ymd_opt(2001, 1, 1)
        .and_then(|day| day.and_hms_opt(12, 0, 0))
        .expect("2001-01-01 12:00:00 is a time")
        .and_utc()
}

/// Tries to write the task run `task_run_id` of the class of `covered` into the
/// leaf [`TASK_RUNS_LEAF_OF_THE_BOUND_TEST`] by the name of the leaf, as a
/// statement of the engine that names a leaf does. Gives the count of the
/// written rows, or the refusal of the server.
async fn try_insert_task_run_into_its_leaf(
    client: &tokio_postgres::Client,
    covered: &CoveredTaskRange,
    task_run_id: Uuid,
) -> Result<u64, tokio_postgres::Error> {
    client
        .execute(
            &format!(
                "INSERT INTO perennial.{TASK_RUNS_LEAF_OF_THE_BOUND_TEST} \
                     (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
                      key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, \
                      trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, \
                      step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, skipped_before, \
                      priority, max_attempts, retention_class_id, origin, hook_index, fired_by, \
                      deadline_scope, invocation, input, trace_carrier, key_text) \
                 VALUES \
                     ($1, NULL, NULL, NULL, $1, \
                      NULL, NULL, NULL, NULL, \
                      NULL, perennial.perennial_now(), perennial.perennial_now(), NULL, 1, 1, 1, \
                      NULL, NULL, NULL, NULL, NULL, \
                      50, 3, $2, 1, NULL, NULL, \
                      NULL, 1, '\\x00'::bytea, NULL, NULL)"
            ),
            &[&task_run_id, &covered.retention_class_id],
        )
        .await
}

async fn insert_open_workflow_run(pool: &TestPool, covered: &CoveredWorkflowRange, run_id: Uuid) {
    sql::query(
        "INSERT INTO perennial.perennial_workflow_runs \
             (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, \
              limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
              started_by_workflow_run_id, fire_command_id, hook_of_workflow_run_id, trace_id, \
              started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, \
              pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, \
              wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, \
              parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, \
              segment_first_seq, wake_up_worker_id, pending_version_id, run_limit_id, \
              started_by_step_seq, hook_of_step_seq, schedule_name_id, skipped_before, state, \
              pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, \
              wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, \
              origin, hook_index, fired_by, ending_task_policy, retention_class_id, input, \
              result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, \
              run_trace_id, run_span_id) \
         VALUES \
             ($1, $1, NULL, $1, NULL, \
              NULL, NULL, NULL, \
              NULL, NULL, NULL, NULL, \
              perennial.perennial_now(), perennial.perennial_now(), NULL, NULL, NULL, NULL, \
              NULL, NULL, NULL, NULL, \
              NULL, NULL, 1, NULL, \
              NULL, 0, 0, 1, NULL, \
              NULL, NULL, NULL, NULL, \
              NULL, NULL, NULL, NULL, 1, \
              NULL, NULL, NULL, 1, 0, 1, \
              0, 0, 1, 2, \
              1, NULL, NULL, NULL, $2, '\\x00'::bytea, \
              NULL, NULL, NULL, NULL, 1, \
              perennial.perennial_mint_trace_id(), perennial.perennial_mint_span_id())",
    )
    .bind(run_id)
    .bind(covered.retention_class_id)
    .execute(pool)
    .await
    .expect("insert open workflow run into covered workflow range");
}

async fn finish_workflow_run(pool: &TestPool, covered: &CoveredWorkflowRange, run_id: Uuid) {
    sql::query(
        "UPDATE perennial.perennial_workflow_runs \
         SET state = 7, ended_at = perennial.perennial_now(), ended_xact_id = 1 \
         WHERE id = $1 AND retention_class_id = $2",
    )
    .bind(run_id)
    .bind(covered.retention_class_id)
    .execute(pool)
    .await
    .expect("finish workflow run");
}

async fn insert_feed_event_row(
    pool: &TestPool,
    covered: &CoveredFeedLeaf,
    position: i64,
    age_days: i32,
) {
    assert!(
        position >= covered.lower_position && position < covered.upper_position,
        "position {position} outside covered feed leaf [{}, {})",
        covered.lower_position,
        covered.upper_position
    );
    let payload = vec![0_u8; 58];
    sql::query(
        "INSERT INTO perennial.perennial_feed_events \
             (position, xact_id, sequenced_at, event_count, events) \
         VALUES \
             ($1, 1, perennial.perennial_now() - make_interval(days => $2), 1, $3)",
    )
    .bind(position)
    .bind(age_days)
    .bind(payload)
    .execute(pool)
    .await
    .expect("insert feed event into covered feed leaf");
}

/// Verifies aligned `ceil(period/16)` leaf creation for `period=14` (`leaf_days=1`),
/// `period=365` (`leaf_days=23`), `period=18250` (`leaf_days=1141`), and forever
/// classes across all task and workflow fact tables, exact `reloptions` (including
/// `fillfactor=63` on `perennial_workflow_run_steps`), pre-validated range CHECKs,
/// idempotency, and zero-wait non-blocking `ATTACH PARTITION` while another
/// session holds `ROW EXCLUSIVE` on the parent.
#[tokio::test]
async fn aligned_leaf_creation_storage_profiles_and_non_blocking_attach() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);

    // Task classes: 14d (leaf_days=1), 365d (leaf_days=23), 18250d (leaf_days=1141), forever.
    register_period_class(&pool, 1, 1, 14, 1).await;
    register_period_class(&pool, 2, 1, 365, 23).await;
    register_period_class(&pool, 3, 1, 18_250, 1_141).await;
    register_forever_class(&pool, 4, 1).await;
    // Workflow classes: 14d (leaf_days=1), forever.
    register_period_class(&pool, 5, 2, 14, 1).await;
    register_forever_class(&pool, 6, 2).await;

    let report = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("initial coverage pass succeeds");

    assert_eq!(report.classes_inspected, 6);
    // Class partitions created:
    // 4 task classes * 6 tables = 24
    // 2 workflow classes * 13 tables = 26 (without perennial_workflow_run_step_outcomes, which is gone)
    // Total = 50
    assert_eq!(report.class_partitions_created, 50);
    // Period leaves attached (4 windows each: current + 3 lead leaves):
    // 3 task period classes * 6 tables * 4 windows = 72
    // 1 workflow period class * 13 tables * 4 windows = 52
    // Total = 124
    assert_eq!(report.leaves_attached, 124);
    // 4 period classes * 4 windows = 16 ranges
    assert_eq!(report.ranges_recorded, 16);

    let today = db_today_utc(&pool).await;

    // Verify exact aligned windows, the bound of each leaf with no CHECK of its own, and reloptions.
    for (class_id, leaf_days) in [(1_i16, 1_u16), (2, 23), (3, 1_141)] {
        let windows = aligned_ranges_ahead(today, leaf_days, 3);
        assert_eq!(windows.len(), 4);
        for (lower_date, upper_date) in windows {
            let expected_lower = boundary_uuid(lower_date);
            let expected_upper = boundary_uuid(upper_date);
            let row = lookup_range_for_id(
                &core,
                StatementLog::Off,
                class_id,
                expected_lower,
                core.caller_work_deadline(),
            )
            .await
            .expect("lookup range")
            .expect("range exists");
            assert_eq!(row.lower_id, expected_lower);
            assert_eq!(row.upper_id, expected_upper);
            assert_eq!(row.state, RangeState::Open);

            for spec in TASK_FACT_TABLES {
                let leaf = period_leaf_name(spec.table_name, class_id, lower_date).unwrap();
                assert_eq!(
                    partition_bound_of(&pool, leaf.as_str()).await,
                    format!("FOR VALUES FROM ('{expected_lower}') TO ('{expected_upper}')"),
                    "{leaf}"
                );
                assert_eq!(
                    own_check_count(&pool, leaf.as_str()).await,
                    0,
                    "the range CHECK of {leaf} is dropped after the attach"
                );
                let opts = reloptions_of(&pool, leaf.as_str()).await;
                assert!(
                    opts.iter().any(|o| o == "fillfactor=100"),
                    "{leaf}: {opts:?}"
                );
                assert!(
                    opts.iter()
                        .any(|o| o == "autovacuum_vacuum_insert_scale_factor=0"),
                    "{leaf}: {opts:?}"
                );
                assert!(
                    opts.iter()
                        .any(|o| o == "autovacuum_vacuum_insert_threshold=100000"),
                    "{leaf}: {opts:?}"
                );
                assert!(
                    opts.iter().any(|o| o == "autovacuum_freeze_min_age=0"),
                    "{leaf}: {opts:?}"
                );
            }
        }
    }

    // Verify all 4 storage profiles on workflow period leaves and forever leaves.
    let (wf_lower, _) = aligned_range_for_date(today, 1);
    for spec in ALL_FACT_TABLES {
        let period_leaf = period_leaf_name(spec.table_name, 5, wf_lower).unwrap();
        let forever_leaf = class_partition_name(spec.table_name, 6).unwrap();
        let expected_ff = format!("fillfactor={}", spec.storage.fillfactor());
        for rel in [period_leaf.as_str(), forever_leaf.as_str()] {
            let opts = reloptions_of(&pool, rel).await;
            assert!(
                opts.iter().any(|o| o == &expected_ff),
                "expected {expected_ff} on {rel}, got {opts:?}"
            );
            assert!(
                opts.iter()
                    .any(|o| o == "autovacuum_vacuum_insert_scale_factor=0"),
                "missing insert scale factor on {rel}: {opts:?}"
            );
        }
    }
    // Spot-check exact fillfactors for the 3 hot-updated workflow tables.
    let wf_runs_opts = reloptions_of(
        &pool,
        period_leaf_name(WORKFLOW_FACT_TABLES[0].table_name, 5, wf_lower)
            .unwrap()
            .as_str(),
    )
    .await;
    assert!(wf_runs_opts.iter().any(|o| o == "fillfactor=70"));
    let wf_steps_opts = reloptions_of(
        &pool,
        period_leaf_name(WORKFLOW_FACT_TABLES[1].table_name, 5, wf_lower)
            .unwrap()
            .as_str(),
    )
    .await;
    assert!(wf_steps_opts.iter().any(|o| o == "fillfactor=63"));
    let wf_signals_opts = reloptions_of(
        &pool,
        period_leaf_name(WORKFLOW_FACT_TABLES[2].table_name, 5, wf_lower)
            .unwrap()
            .as_str(),
    )
    .await;
    assert!(wf_signals_opts.iter().any(|o| o == "fillfactor=90"));

    // Idempotency: second coverage pass does zero work.
    let second = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("idempotent coverage pass");
    assert_eq!(second.class_partitions_created, 0);
    assert_eq!(second.leaves_attached, 0);
    assert_eq!(second.ranges_recorded, 0);

    // Non-blocking attach check: hold ROW EXCLUSIVE on perennial_task_runs in
    // another open transaction while attaching a brand-new future window on
    // the same class!
    let covered_today = covered_task_range(&core, 1, Utc::now()).await;
    let writer = crate::test_support::connect(pool.url()).await;
    writer
        .batch_execute("BEGIN")
        .await
        .expect("begin writer tx");
    let writer_id = uuid_in_range(covered_today.lower_id, 1);
    insert_task_run(&writer, &covered_today, writer_id).await;

    let future_day = today + ChronoDuration::days(10);
    let started = Instant::now();
    let future_report = ensure_partition_coverage(
        &core,
        StatementLog::Off,
        &CoverageOptions {
            explicit_dates: Some((future_day, future_day)),
            ..CoverageOptions::default()
        },
    )
    .await
    .expect("attach succeeds without blocking on ROW EXCLUSIVE writer");
    let elapsed = started.elapsed();
    assert!(
        future_report.leaves_attached >= 5,
        "expected future leaves attached: {future_report:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "non-blocking attach took too long ({elapsed:?})"
    );

    writer
        .batch_execute("ROLLBACK")
        .await
        .expect("rollback writer tx");
    core.close();
}

/// Replays the `perennial_id_range_admit` + tried-lock close race:
/// - While an admitted creator transaction is open, close answers `Busy`
///   immediately without waiting.
/// - Once the creator commits with no live rows, close moves the range to
///   `state = 2` with `closed_at`.
/// - A late `admit_id_ranges` call returns the closed range ID.
#[tokio::test]
async fn admit_id_ranges_and_tried_lock_close_race_replay() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 14, 1).await;

    let past_instant = Utc::now() - ChronoDuration::days(3);
    let covered = covered_task_range(&core, 1, past_instant).await;
    let sample_id = uuid_in_range(covered.lower_id, 5);

    // Session A admits the range and stays open.
    let deadline = core.caller_work_deadline();
    let mut conn_a = core
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("checkout session A");
    let mut tx_a = conn_a
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin tx A");
    let refused_a = admit_id_ranges(&mut tx_a, StatementLog::Off, &[covered.range_id], deadline)
        .await
        .expect("admit range in tx A");
    assert!(refused_a.is_empty(), "open range should admit cleanly");

    // While tx A is open, close must try-lock and immediately return Busy.
    let started = Instant::now();
    let busy_report = close_eligible_ranges(&core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close pass while admitted creator is open");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "close waited instead of try-locking"
    );
    assert_eq!(busy_report.busy_count(), 1, "{busy_report:?}");
    assert_eq!(busy_report.closed_count(), 0);
    assert_eq!(
        range_absence_reason(&core, StatementLog::Off, 1, sample_id, deadline)
            .await
            .unwrap(),
        RangeAbsenceReason::Open
    );

    // Commit tx A (no live work left).
    tx_a.commit(deadline).await.expect("commit tx A");
    drop(conn_a);

    // Next close pass transitions the range to state = 2 with closed_at set.
    let closed_report = close_eligible_ranges(&core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close pass after creator commit");
    assert_eq!(closed_report.closed_count(), 1, "{closed_report:?}");
    assert_eq!(
        closed_report.outcomes,
        vec![RangeCloseOutcome::Closed {
            range_id: covered.range_id,
            retention_class_id: 1,
        }]
    );

    let after = lookup_range_for_id(&core, StatementLog::Off, 1, sample_id, deadline)
        .await
        .expect("lookup closed range")
        .expect("range row exists");
    assert!(matches!(
        after.state,
        RangeState::Closed {
            purged_at: None,
            ..
        }
    ));
    assert_eq!(
        range_absence_reason(&core, StatementLog::Off, 1, sample_id, deadline)
            .await
            .unwrap(),
        RangeAbsenceReason::Closed
    );

    // Late creator calling admit_id_ranges gets the closed range ID back.
    let mut conn_b = core
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("checkout session B");
    let mut tx_b = conn_b
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin tx B");
    let refused_b = admit_id_ranges(&mut tx_b, StatementLog::Off, &[covered.range_id], deadline)
        .await
        .expect("late admit check");
    assert_eq!(refused_b, vec![covered.range_id]);
    tx_b.commit(deadline).await.expect("commit tx B");
    drop(conn_b);
    core.close();
}

/// Verifies that live attempts in `perennial_attempt_queue` and open workflow
/// runs (`ended_at IS NULL`) block close past `upper_id + 5 min`, and that a
/// pinned range (`state = 5`, `purged_at IS NOT NULL`) closes cleanly to
/// `state = 2` once live work finishes.
#[tokio::test]
async fn live_work_blocks_close_and_pinned_range_closes_when_clear() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 14, 1).await;
    register_period_class(&pool, 3, 2, 14, 1).await;

    let past_a = Utc::now() - ChronoDuration::days(4);
    let past_b = Utc::now() - ChronoDuration::days(5);
    let task_range = covered_task_range(&core, 1, past_a).await;
    let wf_range = covered_workflow_range(&core, 3, past_a).await;
    let pinned_range = covered_task_range(&core, 1, past_b).await;

    // 1. Live attempt in perennial_attempt_queue blocks task_range close.
    let attempt_id = uuid_in_range(task_range.lower_id, 10);
    sql::query(
        "INSERT INTO perennial.perennial_attempt_queue \
             (task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until, \
              claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, \
              stop_requested_at, deadline, route_id, worker_id, task_name_id, run_limit_id, \
              priority, state, attempt, claims, origin, suspect_count, stop_cause, \
              retention_class_id, queue_stripe, cluster_stripe) \
         VALUES \
             ($1, NULL, NULL, perennial.perennial_now(), NULL, NULL, \
              NULL, NULL, NULL, NULL, NULL, \
              NULL, NULL, 1, NULL, 1, NULL, \
              50, 1, 1, 0, 1, 0, NULL, \
              1, NULL, NULL)",
    )
    .bind(attempt_id)
    .execute(&pool)
    .await
    .expect("seed live attempt");

    // 2. Open workflow run (ended_at IS NULL) blocks wf_range close.
    let wf_run_id = uuid_in_range(wf_range.lower_id, 10);
    insert_open_workflow_run(&pool, &wf_range, wf_run_id).await;

    // 3. Pinned range (state = 5, purged_at IS NOT NULL) with no live work.
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET state = 5, purged_at = perennial.perennial_now() \
         WHERE range_id = $1",
    )
    .bind(pinned_range.range_id)
    .execute(&pool)
    .await
    .expect("mark range pinned");
    let pinned_probe_id = uuid_in_range(pinned_range.lower_id, 1);
    assert_eq!(
        range_absence_reason(
            &core,
            StatementLog::Off,
            1,
            pinned_probe_id,
            core.caller_work_deadline()
        )
        .await
        .unwrap(),
        RangeAbsenceReason::Pinned
    );

    // Run close: task_range and wf_range are blocked by live work; pinned_range closes!
    let pass1 = close_eligible_ranges(&core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("first close pass");
    assert!(
        pass1
            .outcomes
            .contains(&RangeCloseOutcome::LiveWorkRemaining {
                range_id: task_range.range_id,
                retention_class_id: 1,
            }),
        "{pass1:?}"
    );
    assert!(
        pass1
            .outcomes
            .contains(&RangeCloseOutcome::LiveWorkRemaining {
                range_id: wf_range.range_id,
                retention_class_id: 3,
            }),
        "{pass1:?}"
    );
    assert!(
        pass1.outcomes.contains(&RangeCloseOutcome::Closed {
            range_id: pinned_range.range_id,
            retention_class_id: 1,
        }),
        "{pass1:?}"
    );

    // Confirm pinned range preserved its purged_at timestamp after closing.
    let pinned_after = lookup_range_for_id(
        &core,
        StatementLog::Off,
        1,
        pinned_probe_id,
        core.caller_work_deadline(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        pinned_after.state,
        RangeState::Closed {
            purged_at: Some(_),
            ..
        }
    ));

    // Clear live attempt and finish open workflow run -> both ranges now close.
    sql::query("DELETE FROM perennial.perennial_attempt_queue WHERE task_run_id = $1")
        .bind(attempt_id)
        .execute(&pool)
        .await
        .expect("delete live attempt");
    finish_workflow_run(&pool, &wf_range, wf_run_id).await;

    let pass2 = close_eligible_ranges(&core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("second close pass");
    assert_eq!(pass2.closed_count(), 2, "{pass2:?}");
    core.close();
}

/// Verifies the full drop lifecycle (`state 2 -> 3 -> 4`):
/// - Does not drop before `closed_at + period_days`.
/// - Under an open reader transaction, `DETACH CONCURRENTLY` hits session
///   `lock_timeout` (`55P03`), leaves `inhdetachpending = true`, and returns
///   `DetachDeferred`.
/// - After the reader commits, the next pass runs `DETACH FINALIZE` + `DROP TABLE`
///   across all leaves and preserves the `perennial_partition_ranges` row at
///   `state = 4` with `dropped_at` set.
/// - Workflow range drop drops all 13 fact leaves cleanly.
#[tokio::test]
async fn drop_pass_respects_period_handles_lock_timeout_and_finalizes_to_state_4() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    register_period_class(&pool, 3, 2, 1, 1).await;

    let past = Utc::now() - ChronoDuration::days(5);
    let task_range = covered_task_range(&core, 1, past).await;
    let wf_range = covered_workflow_range(&core, 3, past).await;

    // Close both ranges first.
    let closed = close_eligible_ranges(&core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close past ranges");
    assert_eq!(closed.closed_count(), 2);

    // Move closed_at to 12 hours ago (less than period_days = 1): must NOT drop.
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET closed_at = perennial.perennial_now() - interval '12 hours' \
         WHERE range_id IN ($1, $2)",
    )
    .bind(task_range.range_id)
    .bind(wf_range.range_id)
    .execute(&pool)
    .await
    .expect("set non-expired closed_at");

    let not_yet = drop_expired_ranges(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("drop pass before period expiry");
    assert!(not_yet.fact_outcomes.is_empty(), "{not_yet:?}");
    let first_task_leaf =
        period_leaf_name(TASK_FACT_TABLES[0].table_name, 1, task_range.lower_date).unwrap();
    assert!(relation_exists(&pool, first_task_leaf.as_str()).await);

    // Expire task_range (closed 2 days ago >= 1 day period).
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET closed_at = perennial.perennial_now() - interval '2 days' \
         WHERE range_id = $1",
    )
    .bind(task_range.range_id)
    .execute(&pool)
    .await
    .expect("expire task range");

    // Hold an open reader transaction on perennial_task_runs so DETACH CONCURRENTLY
    // sets inhdetachpending = true and hits session lock_timeout (55P03).
    let reader = crate::test_support::connect(pool.url()).await;
    reader
        .batch_execute("BEGIN")
        .await
        .expect("begin reader tx");
    let _count: i64 = reader
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
        .await
        .expect("read perennial_task_runs")
        .get(0);

    let deferred = drop_expired_ranges(
        &core,
        StatementLog::Off,
        &DropOptions {
            detach_lock_timeout_micros: 150_000,
            ..DropOptions::default()
        },
    )
    .await
    .expect("drop pass under open reader");

    assert_eq!(
        deferred.fact_outcomes,
        vec![RangeDropOutcome::DetachDeferred {
            range_id: task_range.range_id,
            retention_class_id: 1,
            pending_leaf: first_task_leaf.as_str().to_owned(),
        }]
    );

    // Confirm pg_inherits.inhdetachpending = true and catalog state = 3.
    let pending: bool = sql::query_scalar(
        "SELECT i.inhdetachpending \
         FROM pg_inherits i \
         JOIN pg_class c ON c.oid = i.inhrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'perennial' AND c.relname = $1",
    )
    .bind(first_task_leaf.as_str())
    .fetch_one(&pool)
    .await
    .expect("read inhdetachpending");
    assert!(pending, "expected inhdetachpending = true after 55P03");

    let probe_id = uuid_in_range(task_range.lower_id, 1);
    let mid_row = lookup_range_for_id(
        &core,
        StatementLog::Off,
        1,
        probe_id,
        core.caller_work_deadline(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(mid_row.state, RangeState::Detaching { .. }));
    assert_eq!(
        range_absence_reason(
            &core,
            StatementLog::Off,
            1,
            probe_id,
            core.caller_work_deadline()
        )
        .await
        .unwrap(),
        RangeAbsenceReason::LostToRetention
    );

    // End the reader transaction, then run drop again -> FINALIZE + DROP to state 4.
    reader
        .batch_execute("COMMIT")
        .await
        .expect("commit reader tx");
    drop(reader);

    let finalized = drop_expired_ranges(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("finalize and drop pass");
    assert_eq!(
        finalized.fact_outcomes,
        vec![RangeDropOutcome::FinalizedAndDropped {
            range_id: task_range.range_id,
            retention_class_id: 1,
            leaves_finalized: 1,
            leaves_dropped: 6,
        }]
    );

    for spec in TASK_FACT_TABLES {
        let leaf = period_leaf_name(spec.table_name, 1, task_range.lower_date).unwrap();
        assert!(
            !relation_exists(&pool, leaf.as_str()).await,
            "{leaf} should have been dropped"
        );
    }

    // Catalog row stays permanently at state = 4 with dropped_at set.
    let final_row = lookup_range_for_id(
        &core,
        StatementLog::Off,
        1,
        probe_id,
        core.caller_work_deadline(),
    )
    .await
    .unwrap()
    .expect("dropped catalog row must be kept permanently");
    assert!(matches!(final_row.state, RangeState::Dropped { .. }));
    assert_eq!(
        range_absence_reason(
            &core,
            StatementLog::Off,
            1,
            probe_id,
            core.caller_work_deadline()
        )
        .await
        .unwrap(),
        RangeAbsenceReason::LostToRetention
    );

    // Expire workflow range and drop all 13 leaves (none of perennial_workflow_run_step_outcomes, which is gone).
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET closed_at = perennial.perennial_now() - interval '2 days' \
         WHERE range_id = $1",
    )
    .bind(wf_range.range_id)
    .execute(&pool)
    .await
    .expect("expire workflow range");

    let wf_drop = drop_expired_ranges(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("drop expired workflow range");
    assert_eq!(
        wf_drop.fact_outcomes,
        vec![RangeDropOutcome::Dropped {
            range_id: wf_range.range_id,
            retention_class_id: 3,
            leaves_dropped: 13,
        }]
    );
    for spec in ALL_FACT_TABLES {
        let leaf = period_leaf_name(spec.table_name, 3, wf_range.lower_date).unwrap();
        assert!(
            !relation_exists(&pool, leaf.as_str()).await,
            "{leaf} should have been dropped"
        );
    }
    core.close();
}

/// Verifies feed leaf creation (`perennial_feed_make_leaf`) and feed leaf drop
/// (`perennial_feed_drop_decision` -> `DETACH CONCURRENTLY` -> `DROP TABLE` ->
/// `state = 3`), including reader lag gating.
#[tokio::test]
async fn feed_leaf_creation_and_drop_decision_lifecycle() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);

    // Provision leaves of width 10 covering position 10 via the feed guard.
    let leaf1 = covered_feed_leaf(&core, 10, 10).await;
    assert_eq!(leaf1.lower_position, 1);
    assert_eq!(leaf1.upper_position, 11);
    assert!(relation_exists(&pool, &leaf1.leaf_name).await);

    // Also confirm coverage pass respects feed_counter and creates remaining lead leaves.
    let cov = ensure_partition_coverage(
        &core,
        StatementLog::Off,
        &CoverageOptions {
            feed_leaf_positions: 10,
            feed_leaves_ahead: 2,
            ..CoverageOptions::default()
        },
    )
    .await
    .expect("coverage creates feed lead leaves");
    let attached_count: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_feed_leaves WHERE state = 1")
            .fetch_one(&pool)
            .await
            .expect("count attached feed leaves");
    assert!(
        attached_count >= 3,
        "cov={cov:?}, attached={attached_count}"
    );

    // Populate the top position (10) of leaf 1 with an event sequenced 10 days ago
    // and advance perennial_feed_counter.next_position to 11 so leaf 1 is full.
    insert_feed_event_row(&pool, &leaf1, 10, 10).await;
    sql::query("UPDATE perennial.perennial_feed_counter SET next_position = 11")
        .execute(&pool)
        .await
        .expect("advance feed counter past leaf 1");

    // Register a reader at position 1 with max_lag = 20 days -> blocks drop!
    sql::query(
        "INSERT INTO perennial.perennial_feed_readers (reader_id, position, moved_at, max_lag, name) \
         VALUES (1, 1, perennial.perennial_now(), interval '20 days', 'slow-reader')",
    )
    .execute(&pool)
    .await
    .expect("register slow feed reader");

    // The feed drop computes its cutoffs from the clock of retention, which a drop pass writes first.
    let _clock = crate::history::retention_clock::count_time_of_retention(
        &core,
        StatementLog::Off,
        DropOptions::default().feed_keep,
    )
    .await
    .expect("write the clock of retention");
    let blocked = drop_expired_feed_leaves(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("feed drop blocked by reader");
    assert!(blocked.is_empty(), "{blocked:?}");
    assert!(relation_exists(&pool, &leaf1.leaf_name).await);

    // Advance the reader past leaf 1 (position = 11) -> leaf 1 drops cleanly!
    sql::query("UPDATE perennial.perennial_feed_readers SET position = 11 WHERE reader_id = 1")
        .execute(&pool)
        .await
        .expect("advance reader past leaf 1");

    let dropped = drop_expired_feed_leaves(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("feed drop succeeds");
    assert_eq!(
        dropped,
        vec![FeedLeafDropOutcome::Dropped {
            lower_position: 1,
            upper_position: 11,
            leaf_name: leaf1.leaf_name.clone(),
            finalized: false,
        }]
    );
    assert!(!relation_exists(&pool, &leaf1.leaf_name).await);

    let (dropped_below, leaf_state, has_dropped_at): (i64, i16, bool) = sql::query_as(
        "SELECT \
             (SELECT dropped_below FROM perennial.perennial_feed_counter), \
             state, \
             dropped_at IS NOT NULL \
         FROM perennial.perennial_feed_leaves \
         WHERE lower_position = 1",
    )
    .fetch_one(&pool)
    .await
    .expect("verify feed catalog state after drop");
    assert_eq!(dropped_below, 11);
    assert_eq!(leaf_state, 3);
    assert!(has_dropped_at);
    core.close();
}

/// The server message of the refusal `refused`, which must be a CHECK
/// violation (SQLSTATE 23514).
fn check_violation_message(refused: &tokio_postgres::Error) -> String {
    assert_eq!(
        refused.code(),
        Some(&tokio_postgres::error::SqlState::CHECK_VIOLATION),
        "{refused}"
    );
    refused
        .as_db_error()
        .map(|server| server.message().to_owned())
        .expect("a CHECK violation is a server error")
}

/// The partition bounds hold the ranges, with no CHECK of its own on a leaf:
/// a row whose id is outside the range of a leaf is refused by the leaf
/// itself, and a row whose id is outside every range is refused by the
/// table.
#[tokio::test]
async fn a_row_outside_its_range_is_refused_by_the_leaf_and_by_the_table() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 14, 1).await;

    let covered = covered_task_range(&core, 1, noon_of_the_bound_test_day()).await;
    let leaf = period_leaf_name(TASK_FACT_TABLES[0].table_name, 1, covered.lower_date).unwrap();
    assert_eq!(
        leaf.as_str(),
        TASK_RUNS_LEAF_OF_THE_BOUND_TEST,
        "the leaf of the covered day"
    );
    assert_eq!(own_check_count(&pool, leaf.as_str()).await, 0, "{leaf}");

    // Rows inside the range: the table takes one, and the leaf takes one by its name.
    let client = crate::test_support::connect(pool.url()).await;
    insert_task_run(&client, &covered, uuid_in_range(covered.lower_id, 1)).await;
    let by_the_name_of_the_leaf =
        try_insert_task_run_into_its_leaf(&client, &covered, uuid_in_range(covered.lower_id, 2))
            .await
            .expect("the leaf takes a row of its range");
    assert_eq!(by_the_name_of_the_leaf, 1);

    // The same row under the first id above the range, written into the leaf itself.
    let refused_by_the_leaf =
        try_insert_task_run_into_its_leaf(&client, &covered, covered.upper_id)
            .await
            .expect_err("the leaf takes no row above its range");
    let message = check_violation_message(&refused_by_the_leaf);
    assert!(
        message.contains("violates partition constraint"),
        "{message}"
    );

    // The same row under an id above every range, written into the table.
    let above_every_range = boundary_uuid(covered.upper_date + ChronoDuration::days(36_500));
    let refused_by_the_table = try_insert_task_run(&client, &covered, above_every_range)
        .await
        .expect_err("the table takes no row above every range");
    let message = check_violation_message(&refused_by_the_table);
    assert!(message.contains("no partition of relation"), "{message}");

    core.close();
}

/// The feed leaf that covers position 1: the first leaf of the feed. Its name is
/// a constant, so the scan of the partition seeds
/// (`tests/partition_seed_guard.rs`) reads the statement that names it.
const FIRST_FEED_LEAF: &str = "perennial_feed_events_p1";

/// A new feed leaf has no CHECK of its own: `perennial_feed_make_leaf` drops
/// the range CHECK after the attach. The partition bound holds the range,
/// and the leaf refuses a position outside it.
#[tokio::test]
async fn a_new_feed_leaf_keeps_no_check_and_refuses_a_position_outside_its_range() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    let covered = covered_feed_leaf(&core, 1, 1_000).await;
    let leaf = covered.leaf_name.as_str();

    assert_eq!(leaf, FIRST_FEED_LEAF, "the leaf that covers position 1");
    assert_eq!(own_check_count(&pool, leaf).await, 0, "{leaf}");
    assert_eq!(
        partition_bound_of(&pool, leaf).await,
        format!(
            "FOR VALUES FROM ('{}') TO ('{}')",
            covered.lower_position, covered.upper_position
        ),
        "{leaf}"
    );
    let client = crate::test_support::connect(pool.url()).await;
    let refused = client
        .execute(
            &format!(
                "INSERT INTO perennial.{FIRST_FEED_LEAF} \
                     (position, xact_id, sequenced_at, event_count, events) \
                 VALUES ($1, 1, perennial.perennial_now(), 1, '\\x00'::bytea)"
            ),
            &[&covered.upper_position],
        )
        .await
        .expect_err("the feed leaf takes no position above its range");
    let message = check_violation_message(&refused);
    assert!(
        message.contains("violates partition constraint"),
        "{message}"
    );
    core.close();
}

/// The DDL statements of the creation of one new leaf, in their order.
const NEW_LEAF_DDL: [&str; 4] = [
    "create_plain_leaf_like",
    "add_leaf_range_check",
    "attach_partition_range",
    "drop_leaf_range_check",
];

/// The time of a leaf creation has a lock wait for the DDL lock of the leaf and for each of its
/// DDL statements, so no wait of one of them takes the time of the work.
#[test]
fn the_time_of_a_leaf_creation_has_a_lock_wait_for_each_of_its_statements() {
    let ddl_lock = 1;
    let row_of_the_id_range = 1;
    assert_eq!(
        LEAF_CREATE_LOCK_STEPS.get() as usize,
        ddl_lock + NEW_LEAF_DDL.len() + row_of_the_id_range
    );
}

/// One leaf DDL statement of a statement log: its name and its SQL text.
struct LoggedLeafDdl {
    name: String,
    sql: String,
}

/// Runs `work` and gives the leaf DDL statements ([`NEW_LEAF_DDL`]) of its
/// statement log, in the order they ran, with its answer.
async fn leaf_ddl_of<T, F: Future<Output = T>>(work: F) -> (Vec<LoggedLeafDdl>, T) {
    let capture = crate::test_support::LogCapture::new();
    let _installed = capture.set_default();
    let answer = work.await;
    assert_eq!(
        capture.events_past_bound(),
        0,
        "the capture kept every event"
    );
    let statements = capture
        .events()
        .into_iter()
        .filter(|event| event.target == "perennial.sql")
        .filter_map(|event| {
            let name = event.field("statement")?.to_owned();
            NEW_LEAF_DDL
                .contains(&name.as_str())
                .then_some(LoggedLeafDdl {
                    name,
                    sql: event.message,
                })
        })
        .collect();
    (statements, answer)
}

/// The creation of a new leaf sends four DDL statements, in this order: the
/// plain table, its range CHECK, the attach, the drop of the range CHECK.
/// The leaf then has no CHECK of its own.
#[tokio::test]
async fn a_new_leaf_takes_four_ddl_statements_and_keeps_no_check() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 14, 1).await;
    ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("the first coverage pass");

    // One more day, past the leaves of the first pass: one new leaf for each task fact table.
    let day = db_today_utc(&pool).await + ChronoDuration::days(10);
    let one_more_day = CoverageOptions {
        explicit_dates: Some((day, day)),
        ..CoverageOptions::default()
    };
    let (statements, report) = leaf_ddl_of(ensure_partition_coverage(
        &core,
        StatementLog::Info,
        &one_more_day,
    ))
    .await;
    let report = report.expect("the coverage pass of one more day");

    // More leaves than those of the one day only when the UTC day changed between the two passes.
    assert!(
        report.leaves_attached >= TASK_FACT_TABLES.len(),
        "{report:?}"
    );
    let names: Vec<&str> = statements
        .iter()
        .map(|statement| statement.name.as_str())
        .collect();
    let expected: Vec<&str> = (0..report.leaves_attached)
        .flat_map(|_| NEW_LEAF_DDL)
        .collect();
    assert_eq!(names, expected);
    for spec in TASK_FACT_TABLES {
        let leaf = period_leaf_name(spec.table_name, 1, day).unwrap();
        assert_eq!(own_check_count(&pool, leaf.as_str()).await, 0, "{leaf}");
    }
    core.close();
}

/// A leaf that was detached with a plain `DETACH PARTITION` has no CHECK
/// that proves its range. The coverage pass adds the range CHECK again,
/// attaches the leaf and drops the CHECK: three DDL statements. The leaf
/// keeps its row and has no CHECK of its own afterwards.
#[tokio::test]
async fn a_leaf_detached_from_outside_is_attached_again_by_three_ddl_statements() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 14, 1).await;
    let covered = covered_task_range(&core, 1, Utc::now()).await;
    let plan = crate::history::ddl::runtime_names::build_leaf_attach_plan(
        TASK_FACT_TABLES[0],
        1,
        covered.lower_date,
        covered.upper_date,
    )
    .expect("the plan of the leaf");
    let client = crate::test_support::connect(pool.url()).await;
    let stored = uuid_in_range(covered.lower_id, 1);
    insert_task_run(&client, &covered, stored).await;
    client
        .batch_execute(&format!(
            "ALTER TABLE perennial.{} DETACH PARTITION perennial.{}",
            plan.class_partition, plan.leaf
        ))
        .await
        .expect("detach the leaf from outside the engine");

    let (statements, report) = leaf_ddl_of(ensure_partition_coverage(
        &core,
        StatementLog::Info,
        &CoverageOptions::default(),
    ))
    .await;
    let report = report.expect("the coverage pass over the detached leaf");

    assert!(report.leaves_attached >= 1, "{report:?}");
    let of_the_leaf: Vec<&str> = statements
        .iter()
        .filter(|statement| statement.sql.contains(plan.leaf.as_str()))
        .map(|statement| statement.name.as_str())
        .collect();
    assert_eq!(of_the_leaf, NEW_LEAF_DDL[1..]);
    assert_eq!(
        partition_bound_of(&pool, plan.leaf.as_str()).await,
        format!(
            "FOR VALUES FROM ('{}') TO ('{}')",
            covered.lower_id, covered.upper_id
        )
    );
    assert_eq!(own_check_count(&pool, plan.leaf.as_str()).await, 0);
    let kept: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1",
            &[&stored],
        )
        .await
        .expect("read the row of the leaf through the table")
        .get(0);
    assert_eq!(kept, 1);
    core.close();
}

/// What an attach did to establish the range of the rows of its leaf, as the
/// server reports it at `DEBUG1`.
#[derive(Debug, PartialEq, Eq)]
enum AttachWork {
    /// The attach read the rows of the leaf.
    Scanned,
    /// A CHECK of the leaf proved the range, and the attach read no row.
    Proven,
}

/// Attaches the leaf of `plan` on `client` and gives what the server did for
/// it ([`AttachWork`]).
///
/// # Panics
///
/// When the attach fails, or when the server names both kinds of work or
/// none for the leaf.
async fn attach_work_of(
    client: &tokio_postgres::Client,
    notices: &std::sync::Mutex<Vec<String>>,
    plan: &crate::history::ddl::runtime_names::LeafAttachPlan,
) -> AttachWork {
    let seen_before = notices.lock().expect("the notices").len();
    client
        .batch_execute("SET client_min_messages = debug1")
        .await
        .expect("ask for the messages of the attach");
    client
        .batch_execute(&plan.attach.sql())
        .await
        .expect("attach the leaf");
    client
        .batch_execute("RESET client_min_messages")
        .await
        .expect("end the messages of the attach");
    let of_the_attach: Vec<String> = notices.lock().expect("the notices")[seen_before..].to_vec();
    let scanned = of_the_attach.contains(&format!("verifying table \"{}\"", plan.leaf));
    let proven = of_the_attach.contains(&format!(
        "partition constraint for table \"{}\" is implied by existing constraints",
        plan.leaf
    ));
    match (scanned, proven) {
        (true, false) => AttachWork::Scanned,
        (false, true) => AttachWork::Proven,
        (true, true) | (false, false) => {
            panic!("the server named no single work of the attach: {of_the_attach:?}")
        }
    }
}

/// A leaf has no CHECK of its own after its creation. At `DETACH PARTITION
/// ... CONCURRENTLY`, the detach of the engine, PostgreSQL adds a CHECK with
/// the partition constraint to the leaf, and that CHECK proves the range to a
/// later attach: the attach reads no row of the leaf. After a plain detach
/// the leaf has no such CHECK, and the attach reads its rows.
#[tokio::test]
async fn the_attach_of_a_leaf_that_the_engine_detached_reads_no_row_of_it() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 14, 1).await;
    let covered = covered_task_range(&core, 1, Utc::now()).await;
    let plan = crate::history::ddl::runtime_names::build_leaf_attach_plan(
        TASK_FACT_TABLES[0],
        1,
        covered.lower_date,
        covered.upper_date,
    )
    .expect("the plan of the leaf");
    assert_eq!(own_check_count(&pool, plan.leaf.as_str()).await, 0);
    let (client, notices) = crate::test_support::connect_collecting_notices(pool.url()).await;

    // The control: a plain detach leaves no proof, and the attach reads the rows.
    client
        .batch_execute(&format!(
            "ALTER TABLE perennial.{} DETACH PARTITION perennial.{}",
            plan.class_partition, plan.leaf
        ))
        .await
        .expect("detach the leaf with a plain detach");
    assert_eq!(
        attach_work_of(&client, &notices, &plan).await,
        AttachWork::Scanned
    );

    // The detach of the engine.
    let detach = PartitionDdl::DetachConcurrently {
        parent: plan.class_partition.clone(),
        leaf: plan.leaf.clone(),
    };
    client
        .batch_execute(&detach.sql())
        .await
        .expect("detach the leaf as the engine does");
    assert_eq!(
        attach_work_of(&client, &notices, &plan).await,
        AttachWork::Proven
    );
    core.close();
}

/// Verifies the 32-page open-leaf `ANALYZE` rule:
/// - Empty open leaves are NEVER analyzed (`last_analyze IS NULL`).
/// - After filling an open leaf to `>= 32` heap pages (`256 KiB`),
///   `analyze_grown_open_leaves` analyzes it once (`last_analyze IS NOT NULL`).
/// - A subsequent pass performs 0 analyses.
#[tokio::test]
async fn thirty_two_page_analyze_skips_empty_and_analyzes_grown_leaf_once() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 14, 1).await;

    let covered = covered_task_range(&core, 1, Utc::now()).await;
    let leaf = period_leaf_name(TASK_FACT_TABLES[0].table_name, 1, covered.lower_date).unwrap();

    // Empty open leaf must NOT be analyzed.
    let pass1 = analyze_grown_open_leaves(&core, StatementLog::Off, &AnalyzeOptions::default())
        .await
        .expect("analyze pass on empty leaves");
    assert!(pass1.leaves_analyzed.is_empty(), "{pass1:?}");
    let last_analyze_before: Option<chrono::DateTime<Utc>> =
        sql::query_scalar("SELECT last_analyze FROM pg_stat_user_tables WHERE relname = $1")
            .bind(leaf.as_str())
            .fetch_optional(&pool)
            .await
            .expect("read pg_stat_user_tables before")
            .flatten();
    assert!(last_analyze_before.is_none());

    // Fill the open perennial_task_runs leaf beyond 32 heap pages (256 KiB)
    // using deterministic UUIDs inside [covered.lower_id, covered.upper_id).
    let lower_ms = uuid_timestamp_millis(covered.lower_id);
    let ids: Vec<Uuid> = (1_i64..=3_000_i64)
        .map(|offset| {
            let mut bytes = boundary_uuid_from_millis((lower_ms + offset) as u64).into_bytes();
            bytes[12..16].copy_from_slice(&(offset as u32).to_be_bytes());
            Uuid::from_bytes(bytes)
        })
        .collect();
    sql::query(
        "INSERT INTO perennial.perennial_task_runs \
             (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
              key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, \
              trace_id, sent_at, due_at, deadline, task_name_id, route_id, options_id, \
              step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, skipped_before, \
              priority, max_attempts, retention_class_id, origin, hook_index, fired_by, \
              deadline_scope, invocation, input, trace_carrier, key_text) \
         SELECT \
             u, NULL, NULL, NULL, u, \
             NULL, NULL, NULL, NULL, \
             NULL, perennial.perennial_now(), perennial.perennial_now(), NULL, 1, 1, 1, \
             NULL, NULL, NULL, NULL, NULL, \
             50, 3, $2, 1, NULL, NULL, \
             NULL, 1, '\\x00'::bytea, NULL, NULL \
         FROM unnest($1::uuid[]) AS u",
    )
    .bind(&ids)
    .bind(covered.retention_class_id)
    .execute(&pool)
    .await
    .expect("bulk seed perennial_task_runs leaf past 32 heap pages");

    let size_bytes: i64 =
        sql::query_scalar("SELECT pg_relation_size(('perennial.' || $1)::regclass)")
            .bind(leaf.as_str())
            .fetch_one(&pool)
            .await
            .expect("read pg_relation_size");
    assert!(
        size_bytes >= 32 * 8_192,
        "expected leaf {leaf} >= 256 KiB, got {size_bytes} bytes"
    );

    // First analyze pass after crossing 32 pages analyzes the leaf once.
    let pass2 = analyze_grown_open_leaves(&core, StatementLog::Off, &AnalyzeOptions::default())
        .await
        .expect("analyze pass on grown leaf");
    assert_eq!(pass2.leaves_analyzed, vec![leaf.as_str().to_owned()]);

    let last_analyze_after: Option<chrono::DateTime<Utc>> =
        sql::query_scalar("SELECT last_analyze FROM pg_stat_user_tables WHERE relname = $1")
            .bind(leaf.as_str())
            .fetch_one(&pool)
            .await
            .expect("read pg_stat_user_tables after");
    assert!(
        last_analyze_after.is_some(),
        "expected last_analyze to be populated after ANALYZE"
    );

    // Second analyze pass performs 0 analyses.
    let pass3 = analyze_grown_open_leaves(&core, StatementLog::Off, &AnalyzeOptions::default())
        .await
        .expect("second analyze pass on already-analyzed leaf");
    assert!(pass3.leaves_analyzed.is_empty(), "{pass3:?}");
    core.close();
}

/// Verifies `run_partition_maintenance_pass` orchestrates coverage, close,
/// drop, and analyze end-to-end, and that a drop pass encountering unexpected
/// live work on a closed range safely reopens the range instead of dropping it.
#[tokio::test]
async fn full_maintenance_pass_and_drop_live_work_safety_reopen() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;

    // Seed an expired closed range that unexpectedly still has a live attempt
    // in perennial_attempt_queue: drop must reopen it (state = 1, closed_at = NULL)
    // and keep all 6 leaves intact.
    let past = Utc::now() - ChronoDuration::days(6);
    let guarded_range = covered_task_range(&core, 1, past).await;
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET state = 2, closed_at = perennial.perennial_now() - interval '2 days' \
         WHERE range_id = $1",
    )
    .bind(guarded_range.range_id)
    .execute(&pool)
    .await
    .expect("force range closed");

    let live_id = uuid_in_range(guarded_range.lower_id, 42);
    sql::query(
        "INSERT INTO perennial.perennial_attempt_queue \
             (task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until, \
              claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, \
              stop_requested_at, deadline, route_id, worker_id, task_name_id, run_limit_id, \
              priority, state, attempt, claims, origin, suspect_count, stop_cause, \
              retention_class_id, queue_stripe, cluster_stripe) \
         VALUES \
             ($1, NULL, NULL, perennial.perennial_now(), NULL, NULL, \
              NULL, NULL, NULL, NULL, NULL, \
              NULL, NULL, 1, NULL, 1, NULL, \
              50, 1, 1, 0, 1, 0, NULL, \
              1, NULL, NULL)",
    )
    .bind(live_id)
    .execute(&pool)
    .await
    .expect("seed unexpected live attempt on closed range");

    let report = run_partition_maintenance_pass(
        &core,
        StatementLog::Off,
        &CoverageOptions::default(),
        &CloseOptions::default(),
        &DropOptions::default(),
        &AnalyzeOptions::default(),
    )
    .await
    .expect("full maintenance pass succeeds");

    assert!(report.coverage.expect_done().leaves_attached >= 15);
    assert!(
        report.drop.expect_done().fact_outcomes.contains(
            &RangeDropOutcome::ReopenedDueToLiveWork {
                range_id: guarded_range.range_id,
                retention_class_id: 1,
            }
        ),
        "{:?}",
        report.drop
    );

    let after = lookup_range_for_id(
        &core,
        StatementLog::Off,
        1,
        live_id,
        core.caller_work_deadline(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(after.state, RangeState::Open);
    for spec in TASK_FACT_TABLES {
        let leaf = period_leaf_name(spec.table_name, 1, guarded_range.lower_date).unwrap();
        assert!(
            relation_exists(&pool, leaf.as_str()).await,
            "{leaf} must stay"
        );
    }
    core.close();
}

// ---------------------------------------------------------------------------
// No gate: the passes of two workers at once, and the tried DDL locks.
// ---------------------------------------------------------------------------

use std::sync::Arc;

use crate::history::names::FEED_EVENTS;
use crate::history::periods::uuid_utc_date;
use crate::history::purge::test_fixture::purged_class_of;
use crate::history::purge::{run_purge_pass, PurgeOptions, PurgePlaces};
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_db::db::CorePool;
use perennial_core_model::core::defaults::LOCK_NS_PARTITION_DDL;

/// The days that the two workers of the two-worker test run through: more
/// than the period of the 14 day class and its leaf, so a range closes and
/// drops.
const TWO_WORKER_DAYS: u32 = 18;

/// One day, in whole seconds of the test clock.
const DAY: Duration = Duration::from_secs(86_400);

/// A session that holds the DDL lock of `relation` until it is dropped.
async fn hold_ddl_lock(url: &str, relation: &str) -> tokio_postgres::Client {
    let holder = crate::test_support::connect(url).await;
    let got: bool = holder
        .query_one(
            "SELECT pg_try_advisory_lock($1::integer, hashtext($2::text))",
            &[&LOCK_NS_PARTITION_DDL, &relation],
        )
        .await
        .expect("take the DDL lock")
        .get(0);
    assert!(got, "the DDL lock of {relation} was free");
    holder
}

/// Releases the advisory DDL lock on `relation` synchronously before
/// returning, avoiding the race where dropping `tokio_postgres::Client` closes
/// the backend asynchronously while the next pass already checks the lock.
async fn release_ddl_lock(holder: tokio_postgres::Client, relation: &str) {
    let released: bool = holder
        .query_one(
            "SELECT pg_advisory_unlock($1::integer, hashtext($2::text))",
            &[&LOCK_NS_PARTITION_DDL, &relation],
        )
        .await
        .expect("release the DDL lock")
        .get(0);
    assert!(released, "the DDL lock of {relation} was held");
}

async fn init_feed_counter(fx: &TaskSendFixture) {
    sql::query(
        "INSERT INTO perennial.perennial_feed_counter (next_position, dropped_below, pending_from, open_xact_ids, whole_look_at) \
         VALUES (1, 1, pg_current_xact_id()::text::bigint, '{}', '-infinity') ON CONFLICT ((true)) DO NOTHING",
    )
    .execute(&fx.pool)
    .await
    .expect("initialize the feed counter");
}

/// The oldest range of the class: its id, state code and lower date.
async fn oldest_range(fx: &TaskSendFixture, class: i16) -> (i32, i16, NaiveDate) {
    let row = sql::query(
        "SELECT range_id, state, lower_id FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 ORDER BY range_id LIMIT 1",
    )
    .bind(class)
    .fetch_one(&fx.pool)
    .await
    .expect("read the oldest range");
    let lower_id: Uuid = row.get("lower_id");
    (
        row.get("range_id"),
        row.get("state"),
        uuid_utc_date(lower_id).expect("a timestamp id"),
    )
}

/// A leaf that another session is creating is left to it: the pass writes
/// neither the leaf nor the range row, counts the unit, and the pass after
/// the other session ended makes both.
#[tokio::test]
async fn a_leaf_creation_that_another_session_holds_is_left_to_it_and_made_at_the_next_pass() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    fx.advance_clock(3 * DAY).await;
    let today = db_today_utc(&fx.pool).await;
    let (lower_date, _upper) = *aligned_ranges_ahead(today, 1, 2).last().expect("a window");
    let leaf = period_leaf_name("perennial_task_runs", class, lower_date).expect("a leaf name");
    let holder = hold_ddl_lock(fx.pool.url(), leaf.as_str()).await;

    let report =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass");
    assert!(report.units_held_by_another_worker >= 1, "{report:?}");
    assert!(!relation_exists(&fx.pool, leaf.as_str()).await);
    let rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 AND lower_id = $2",
    )
    .bind(class)
    .bind(boundary_uuid(lower_date))
    .fetch_one(&fx.pool)
    .await
    .expect("count the range rows");
    assert_eq!(
        rows, 0,
        "no range row before every leaf of the window is attached"
    );

    release_ddl_lock(holder, leaf.as_str()).await;
    let later = ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("the next coverage pass");
    assert_eq!(later.units_held_by_another_worker, 0, "{later:?}");
    assert!(relation_exists(&fx.pool, leaf.as_str()).await);
}

/// A detach that another session runs on the same parent is left to it: the drop pass writes
/// the held outcome and no detach, and the pass after finishes the drop.
#[tokio::test]
async fn a_detach_that_another_session_holds_is_left_to_it_and_dropped_at_the_next_pass() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    let (range_id, _state, lower_date) = oldest_range(&fx, class).await;
    fx.advance_clock(2 * DAY).await;
    let closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(closed.closed_count() >= 1, "{closed:?}");
    fx.advance_clock(15 * DAY).await;

    let leaf = period_leaf_name("perennial_task_runs", class, lower_date).expect("a leaf name");
    let parent =
        class_partition_name("perennial_task_runs", class).expect("a class partition name");
    let holder = hold_ddl_lock(fx.pool.url(), parent.as_str()).await;
    let held = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a drop pass");
    assert!(
        held.fact_outcomes
            .contains(&RangeDropOutcome::HeldByAnotherWorker {
                range_id,
                retention_class_id: class,
            }),
        "{held:?}"
    );
    assert!(
        relation_exists(&fx.pool, leaf.as_str()).await,
        "no detach ran"
    );

    release_ddl_lock(holder, parent.as_str()).await;
    let later = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("the next drop pass");
    assert!(
        later
            .fact_outcomes
            .iter()
            .any(|outcome| matches!(outcome, RangeDropOutcome::Dropped { range_id: dropped, .. } if *dropped == range_id)),
        "{later:?}"
    );
    assert!(!relation_exists(&fx.pool, leaf.as_str()).await);
    assert_eq!(oldest_range(&fx, class).await.1, 4);
}

/// A feed leaf that another session is creating is left to it, and the next
/// pass makes the leaves.
#[tokio::test]
async fn a_feed_leaf_creation_that_another_session_holds_is_left_to_it() {
    let fx = TaskSendFixture::new().await;
    init_feed_counter(&fx).await;
    // Two leaf widths of positions were sequenced: the feed needs more leaves ahead.
    sql::query(
        "UPDATE perennial.perennial_feed_counter SET next_position = next_position + 134217728",
    )
    .execute(&fx.pool)
    .await
    .expect("advance the feed counter");
    let holder = hold_ddl_lock(fx.pool.url(), FEED_EVENTS).await;

    let report =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass");
    assert!(report.units_held_by_another_worker >= 1, "{report:?}");
    assert!(report.feed_leaves_created.is_empty(), "{report:?}");

    release_ddl_lock(holder, FEED_EVENTS).await;
    let later = ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("the next coverage pass");
    assert_eq!(later.units_held_by_another_worker, 0, "{later:?}");
    assert!(!later.feed_leaves_created.is_empty(), "{later:?}");
}

/// One worker's turn of every maintenance pass and the purge, at once with
/// another worker's: both end clean, and the database is consistent: no
/// range stays detaching, a range dropped once, every attached leaf has its
/// range row.
#[tokio::test]
async fn two_workers_running_every_maintenance_pass_at_the_same_time_leave_one_consistent_state() {
    let fx = TaskSendFixture::new().await;
    init_feed_counter(&fx).await;
    let first: Arc<CorePool> = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4));
    let second: Arc<CorePool> = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4));

    for _day in 0..TWO_WORKER_DAYS {
        fx.advance_clock(DAY).await;
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut turns = Vec::new();
        for pool in [Arc::clone(&first), Arc::clone(&second)] {
            let barrier = Arc::clone(&barrier);
            turns.push(tokio::spawn(async move {
                barrier.wait().await;
                let report = run_partition_maintenance_pass(
                    &pool,
                    StatementLog::Off,
                    &CoverageOptions::default(),
                    &CloseOptions::default(),
                    &DropOptions::default(),
                    &AnalyzeOptions::default(),
                )
                .await?;
                let purge = run_purge_pass(
                    &pool,
                    StatementLog::Off,
                    &PurgeOptions::default(),
                    &mut PurgePlaces::default(),
                )
                .await?;
                Ok::<_, crate::history::errors::HistoryError>((report, purge))
            }));
        }
        for turn in turns {
            let (report, purge) = turn
                .await
                .expect("the turn task")
                .expect("a turn of every pass beside another worker's");
            assert!(purge.failures.is_empty(), "{:?}", purge.failures);
            assert!(report
                .drop
                .expect_done()
                .fact_outcomes
                .iter()
                .all(|outcome| !matches!(outcome, RangeDropOutcome::ReopenedDueToLiveWork { .. })));
        }
    }

    // A window whose leaves were made by both workers gets its range row at the
    // next pass of either; one more pass of one worker settles the last day.
    let _settled = run_partition_maintenance_pass(
        &first,
        StatementLog::Off,
        &CoverageOptions::default(),
        &CloseOptions::default(),
        &DropOptions::default(),
        &AnalyzeOptions::default(),
    )
    .await
    .expect("the settling pass");

    let stuck: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges WHERE state = 3",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("count the detaching ranges");
    assert_eq!(stuck, 0, "no range stays detaching");
    let dropped: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges WHERE state = 4",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("count the dropped ranges");
    assert!(dropped >= 1, "a range was dropped");
    let orphan_leaves: String = sql::query_scalar(
        "SELECT count(*)::text || ' e.g. ' \
                || coalesce((array_agg(c.relname::text || '=' || coalesce(st.state::text, 'norow')))[1:5]::text, '') \
         FROM pg_inherits i \
         JOIN pg_class c ON c.oid = i.inhrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_class p ON p.oid = i.inhparent \
         LEFT JOIN LATERAL ( \
             SELECT r.state FROM perennial.perennial_partition_ranges r \
             WHERE c.relname = 'perennial_task_runs_c' || r.retention_class_id \
                               || '_' || to_char(perennial.perennial_uuid_time(r.lower_id) \
                                                 AT TIME ZONE 'UTC', 'YYYYMMDD') \
             LIMIT 1) st ON true \
         WHERE n.nspname = 'perennial' AND c.relkind = 'r' \
           AND p.relname LIKE 'perennial\\_task\\_runs\\_c%' \
           AND coalesce(st.state, 0) NOT IN (1, 2, 5)",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("count the leaves with no live range row");
    assert!(
        orphan_leaves.starts_with("0 "),
        "every attached leaf has a range row that is not dropped: {orphan_leaves}"
    );
}

/// A forever class has no range row, no close, no drop and no purge: its
/// records stay through any number of years of the test clock. The coverage
/// pass writes no range row for it. A range row that is written for it by
/// hand is never a candidate of the purge or of the drop: it is never purged,
/// detached or dropped.
#[tokio::test]
async fn forever_class_never_pruned() {
    let fx = TaskSendFixture::new().await;
    let class = fx.forever_class;
    let item =
        crate::history::enqueue::TaskSendItem::new("plain_task", class, br#"{"n":1}"#.to_vec());
    let prepared = crate::history::enqueue::prepare_task_send(
        &item,
        &crate::history::enqueue::PrepareSendConfig::default(),
    )
    .expect("prepare");
    let id = match crate::broker::enqueue_task::send_task(
        &fx.core,
        StatementLog::Off,
        crate::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &prepared,
        crate::broker::enqueue_task::SendMode::Fresh,
    )
    .await
    .expect("send")
    .item
    {
        crate::broker::enqueue_task::SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    fx.end_task_run_completed(id, class).await;

    let _covered = run_partition_maintenance_pass(
        &fx.core,
        StatementLog::Off,
        &CoverageOptions::default(),
        &CloseOptions::default(),
        &DropOptions::default(),
        &AnalyzeOptions::default(),
    )
    .await
    .expect("a coverage pass");
    let ranges_after_coverage: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges WHERE retention_class_id = $1",
    )
    .bind(class)
    .fetch_one(&fx.pool)
    .await
    .expect("count the ranges");
    assert_eq!(ranges_after_coverage, 0, "a forever class has no range row");

    // A range row of the forever class, written by hand, over a span that
    // is long past: the purge and the drop must not pick it.
    let planted_lower = uuid::Uuid::from_u128(1_000_u128 << 80);
    let planted_upper = uuid::Uuid::from_u128(2_000_u128 << 80);
    let (planted_range, inserted) =
        crate::history::partitions::catalog::ensure_partition_range_row(
            &fx.core,
            StatementLog::Off,
            class,
            planted_lower,
            planted_upper,
        )
        .await
        .expect("write a range row by hand");
    assert!(inserted);

    for years in 0..3_u64 {
        fx.advance_clock(400 * DAY).await;
        // The purge first: it sees the planted row while it is open.
        let purge = run_purge_pass(
            &fx.core,
            StatementLog::Off,
            &PurgeOptions::default(),
            &mut PurgePlaces::default(),
        )
        .await
        .expect("a purge pass");
        assert!(
            purge
                .ranges
                .iter()
                .all(|outcome| purged_class_of(outcome) != Some(class)),
            "year {years}: {purge:?}"
        );
        let _ = run_partition_maintenance_pass(
            &fx.core,
            StatementLog::Off,
            &CoverageOptions::default(),
            &CloseOptions::default(),
            &DropOptions::default(),
            &AnalyzeOptions::default(),
        )
        .await
        .expect("a maintenance pass");
    }
    let kept: i64 =
        sql::query_scalar("SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1")
            .bind(id)
            .fetch_one(&fx.pool)
            .await
            .expect("count the task run");
    assert_eq!(kept, 1, "a forever record stays");
    let planted_state: (i16, bool, bool) = sql::query_as(
        "SELECT state, purged_at IS NULL, dropped_at IS NULL \
         FROM perennial.perennial_partition_ranges WHERE range_id = $1",
    )
    .bind(planted_range)
    .fetch_one(&fx.pool)
    .await
    .expect("read the planted range row");
    assert!(
        matches!(planted_state, (1 | 2, true, true)),
        "the planted row of a forever class is never purged, detached or dropped: {planted_state:?}"
    );
}

// ---------------------------------------------------------------------------
// One pending detach for each parent.
// ---------------------------------------------------------------------------

/// The server allows one pending `DETACH ... CONCURRENTLY` for each parent:
/// while a leaf of a class partition waits for an old transaction, the detach
/// of any other leaf of the same class partition fails with SQLSTATE `55000`.
/// The detach lock is on the parent, and a worker that holds it finishes the
/// pending detach of another leaf before it detaches its own. Two workers run
/// the drop pass over two ranges of one class: the first leaves a leaf
/// pending under an open reader, the second drops the other range while the
/// first leaf is still pending, and two passes at once end clean.
#[tokio::test]
async fn a_leaf_detaches_while_another_leaf_of_its_parent_is_pending_and_two_workers_end_clean() {
    let pool = crate::test_support::migrated_pool().await;
    let first_worker = session_core_pool_for_test_url(pool.url(), 4);
    let second_worker = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    let older = covered_task_range(&first_worker, 1, Utc::now() - ChronoDuration::days(6)).await;
    let newer = covered_task_range(&first_worker, 1, Utc::now() - ChronoDuration::days(5)).await;
    let closed = close_eligible_ranges(&first_worker, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close past ranges");
    assert_eq!(closed.closed_count(), 2, "{closed:?}");
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET closed_at = perennial.perennial_now() - interval '2 days' \
         WHERE range_id IN ($1, $2)",
    )
    .bind(older.range_id)
    .bind(newer.range_id)
    .execute(&pool)
    .await
    .expect("expire both ranges");
    let table = TASK_FACT_TABLES[0].table_name;
    let older_leaf = period_leaf_name(table, 1, older.lower_date).unwrap();
    let newer_leaf = period_leaf_name(table, 1, newer.lower_date).unwrap();

    // The first worker detaches the older range under an open reader: its
    // first leaf stays pending. Only this range is a candidate of the pass.
    let reader = crate::test_support::connect(pool.url()).await;
    reader.batch_execute("BEGIN").await.expect("begin reader");
    let _count: i64 = reader
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
        .await
        .expect("read perennial_task_runs")
        .get(0);
    let short = DropOptions {
        detach_lock_timeout_micros: 150_000,
        max_ranges_per_pass: Some(1),
        ..DropOptions::default()
    };
    let deferred = drop_expired_ranges(&first_worker, StatementLog::Off, &short)
        .await
        .expect("the first worker's pass under the open reader");
    assert_eq!(
        deferred.fact_outcomes,
        vec![RangeDropOutcome::DetachDeferred {
            range_id: older.range_id,
            retention_class_id: 1,
            pending_leaf: older_leaf.as_str().to_owned(),
        }]
    );
    reader.batch_execute("COMMIT").await.expect("commit reader");
    drop(reader);

    // Take the older range out of the next pass: its leaf stays pending.
    sql::query("UPDATE perennial.perennial_partition_ranges SET state = 2, closed_at = perennial.perennial_now() WHERE range_id = $1")
        .bind(older.range_id)
        .execute(&pool)
        .await
        .expect("hold the older range back");

    // The second worker drops the newer range while the older leaf is pending.
    let second = drop_expired_ranges(&second_worker, StatementLog::Off, &DropOptions::default())
        .await
        .expect("the second worker's pass");
    assert_eq!(
        second.fact_outcomes,
        vec![RangeDropOutcome::Dropped {
            range_id: newer.range_id,
            retention_class_id: 1,
            leaves_dropped: 6,
        }],
        "the newer range detaches although the older leaf was pending"
    );
    assert!(!relation_exists(&pool, newer_leaf.as_str()).await);

    // Both ranges are candidates again; two passes run at once.
    sql::query("UPDATE perennial.perennial_partition_ranges SET state = 3 WHERE range_id = $1")
        .bind(older.range_id)
        .execute(&pool)
        .await
        .expect("make the older range a candidate again");
    let options = DropOptions::default();
    let (left, right) = tokio::join!(
        drop_expired_ranges(&first_worker, StatementLog::Off, &options),
        drop_expired_ranges(&second_worker, StatementLog::Off, &options),
    );
    left.expect("the first worker's concurrent pass");
    right.expect("the second worker's concurrent pass");
    let later = drop_expired_ranges(&first_worker, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a pass after the concurrent passes");
    assert!(
        later
            .fact_outcomes
            .iter()
            .all(|outcome| !matches!(outcome, RangeDropOutcome::DetachDeferred { .. })),
        "{later:?}"
    );
    assert!(!relation_exists(&pool, older_leaf.as_str()).await);
    let dropped: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges WHERE range_id IN ($1, $2) AND state = 4",
    )
    .bind(older.range_id)
    .bind(newer.range_id)
    .fetch_one(&pool)
    .await
    .expect("count the dropped ranges");
    assert_eq!(dropped, 2);
    first_worker.close();
    second_worker.close();
}

/// A failed read of the close candidates keeps its retry rule: a lock
/// refusal (`55P03`) may clear, so the failure is retryable; a refusal of a
/// relation that is gone (`42P01`) does not clear, so it is not.
#[tokio::test]
async fn a_failed_candidate_read_keeps_its_retry_rule() {
    use crate::test_support::TestDatabase;

    let locked = crate::test_support::installed_database().await;
    locked
        .client()
        .batch_execute(&format!(
            "ALTER DATABASE \"{}\" SET lock_timeout = '100ms'",
            locked.name()
        ))
        .await
        .expect("bound the lock wait of the database");
    let locker = locked.connect().await;
    locker
        .batch_execute(
            "BEGIN; LOCK TABLE perennial.perennial_partition_ranges IN ACCESS EXCLUSIVE MODE",
        )
        .await
        .expect("lock the candidate table");
    let pool = session_core_pool_for_test_url(locked.url(), 2);

    let refused = close_eligible_ranges(&pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect_err("the read waits for the lock and is refused");

    assert!(matches!(refused, HistoryError::Statement(_)), "{refused:?}");
    assert!(refused.is_retryable(), "{refused}");
    locker.batch_execute("ROLLBACK").await.expect("release");
    drop(locker);
    pool.close();
    locked.drop().await;

    let gone = crate::test_support::installed_database().await;
    gone.client()
        .batch_execute("DROP TABLE perennial.perennial_partition_ranges CASCADE")
        .await
        .expect("drop the candidate table");
    let pool = session_core_pool_for_test_url(gone.url(), 2);

    let refused = close_eligible_ranges(&pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect_err("the read of a missing relation is refused");

    assert!(matches!(refused, HistoryError::Statement(_)), "{refused:?}");
    assert!(!refused.is_retryable(), "{refused}");
    pool.close();
    gone.drop().await;
}

/// Closes the range of `class` that covers `at` and ends its retention
/// period, so a drop pass takes it as a candidate. Returns the range.
async fn expired_closed_task_range(
    pool: &TestPool,
    core: &CorePool,
    class: i16,
    at: chrono::DateTime<Utc>,
) -> CoveredTaskRange {
    let range = covered_task_range(core, class, at).await;
    let closed = close_eligible_ranges(core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close past ranges");
    assert!(closed.closed_count() >= 1, "{closed:?}");
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET closed_at = perennial.perennial_now() - interval '2 days' \
         WHERE range_id = $1",
    )
    .bind(range.range_id)
    .execute(pool)
    .await
    .expect("expire the closed range");
    range
}

async fn state_of_range(pool: &TestPool, range_id: i32) -> i16 {
    sql::query_scalar("SELECT state FROM perennial.perennial_partition_ranges WHERE range_id = $1")
        .bind(range_id)
        .fetch_one(pool)
        .await
        .expect("read the range state")
}

/// The detach lock timeout of a drop pass is positive. A zero is refused
/// before the pass reads a candidate or writes anything, by both the range
/// drop and the feed leaf drop, and the refusal is not retryable.
#[tokio::test]
async fn a_drop_pass_with_a_zero_detach_lock_timeout_is_refused_before_it_writes() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    let range =
        expired_closed_task_range(&pool, &core, 1, Utc::now() - ChronoDuration::days(5)).await;
    let leaf = period_leaf_name(TASK_FACT_TABLES[0].table_name, 1, range.lower_date).unwrap();
    let zero = DropOptions {
        detach_lock_timeout_micros: 0,
        ..DropOptions::default()
    };

    let ranges = drop_expired_ranges(&core, StatementLog::Off, &zero)
        .await
        .expect_err("a zero timeout is refused by the range drop");
    let feed = crate::history::maintenance::pruning::drop_expired_feed_leaves(
        &core,
        StatementLog::Off,
        &zero,
    )
    .await
    .expect_err("a zero timeout is refused by the feed leaf drop");

    for refused in [ranges, feed] {
        assert!(
            matches!(&refused, HistoryError::ReadContract(breach)
                if breach.subject() == "the lock wait of a partition detach"),
            "{refused:?}"
        );
        assert!(!refused.is_retryable(), "{refused}");
    }
    assert_eq!(state_of_range(&pool, range.range_id).await, 2);
    assert!(relation_exists(&pool, leaf.as_str()).await);
    core.close();
}

/// A leaf that another worker detached before this pass is counted as dropped
/// with the others, and a leaf that is gone is skipped: the range still ends
/// at state 4.
#[tokio::test]
async fn a_range_whose_leaves_were_detached_or_dropped_out_of_band_is_still_dropped() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    let range =
        expired_closed_task_range(&pool, &core, 1, Utc::now() - ChronoDuration::days(5)).await;
    let first_table = TASK_FACT_TABLES[0].table_name;
    let second_table = TASK_FACT_TABLES[1].table_name;
    let detached_leaf = period_leaf_name(first_table, 1, range.lower_date).unwrap();
    let gone_leaf = period_leaf_name(second_table, 1, range.lower_date).unwrap();
    let first_parent = class_partition_name(first_table, 1).unwrap();
    sql::query(&format!(
        "ALTER TABLE perennial.{first_parent} DETACH PARTITION perennial.{detached_leaf}"
    ))
    .execute(&pool)
    .await
    .expect("detach one leaf out of band");
    sql::query(&format!("DROP TABLE perennial.{gone_leaf}"))
        .execute(&pool)
        .await
        .expect("drop another leaf out of band");

    let pass = drop_expired_ranges(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("the drop pass");

    assert_eq!(
        pass.fact_outcomes,
        vec![RangeDropOutcome::Dropped {
            range_id: range.range_id,
            retention_class_id: 1,
            leaves_dropped: TASK_FACT_TABLES.len() - 1,
        }]
    );
    assert!(!relation_exists(&pool, detached_leaf.as_str()).await);
    assert_eq!(state_of_range(&pool, range.range_id).await, 4);
    core.close();
}

/// A bound of zero ranges is a bound: a close pass and a drop pass with it
/// inspect and act on no range, and the ranges keep their states.
#[tokio::test]
async fn a_pass_bounded_to_zero_ranges_acts_on_no_range() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    let older = covered_task_range(&core, 1, Utc::now() - ChronoDuration::days(6)).await;
    let newer = covered_task_range(&core, 1, Utc::now() - ChronoDuration::days(5)).await;

    let close_none = close_eligible_ranges(
        &core,
        StatementLog::Off,
        &CloseOptions {
            max_ranges_per_pass: Some(0),
            ..CloseOptions::default()
        },
    )
    .await
    .expect("a close pass bounded to zero");
    assert_eq!(close_none.candidates_checked, 0, "{close_none:?}");
    assert!(close_none.outcomes.is_empty());
    assert_eq!(state_of_range(&pool, older.range_id).await, 1);
    assert_eq!(state_of_range(&pool, newer.range_id).await, 1);

    let closed = close_eligible_ranges(&core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("an unbounded close pass");
    assert_eq!(closed.closed_count(), 2, "{closed:?}");
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET closed_at = perennial.perennial_now() - interval '2 days' \
         WHERE range_id IN ($1, $2)",
    )
    .bind(older.range_id)
    .bind(newer.range_id)
    .execute(&pool)
    .await
    .expect("expire both ranges");

    let drop_none = drop_expired_ranges(
        &core,
        StatementLog::Off,
        &DropOptions {
            max_ranges_per_pass: Some(0),
            ..DropOptions::default()
        },
    )
    .await
    .expect("a drop pass bounded to zero");
    assert!(drop_none.fact_outcomes.is_empty(), "{drop_none:?}");
    assert_eq!(state_of_range(&pool, older.range_id).await, 2);
    assert_eq!(state_of_range(&pool, newer.range_id).await, 2);
    core.close();
}

/// Waits until a `DETACH PARTITION ... CONCURRENTLY` statement of the
/// database waits for a lock.
async fn wait_for_a_waiting_detach(pool: &TestPool) {
    for _ in 0..200 {
        let waiting: i64 = sql::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND state = 'active' \
               AND wait_event_type = 'Lock' AND query ILIKE '%DETACH PARTITION%CONCURRENTLY%'",
        )
        .fetch_one(pool)
        .await
        .expect("read the waiting detaches");
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("no detach waited for a lock");
}

/// Whether a session that is none of the detaching ones can take the DDL lock
/// of `relation` now.
async fn ddl_lock_is_free(url: &str, relation: &str) -> bool {
    let probe = crate::test_support::connect(url).await;
    let got: bool = probe
        .query_one(
            "SELECT pg_try_advisory_lock($1::integer, hashtext($2::text))",
            &[&LOCK_NS_PARTITION_DDL, &relation],
        )
        .await
        .expect("try the DDL lock")
        .get(0);
    got
}

/// A drop pass that is cancelled while its detach waits holds the session
/// lock of the parent. The lock goes with the connection: the cancelled
/// connection is not given back to the pool, so a session of another worker
/// takes the lock after the backend ended.
#[tokio::test]
async fn a_cancelled_detach_frees_the_ddl_lock_of_its_parent() {
    let pool = crate::test_support::migrated_pool().await;
    let core = Arc::new(session_core_pool_for_test_url(pool.url(), 4));
    register_period_class(&pool, 1, 1, 1, 1).await;
    let _range =
        expired_closed_task_range(&pool, &core, 1, Utc::now() - ChronoDuration::days(5)).await;
    let parent = class_partition_name(TASK_FACT_TABLES[0].table_name, 1).unwrap();

    let reader = crate::test_support::connect(pool.url()).await;
    reader.batch_execute("BEGIN").await.expect("begin reader");
    let _count: i64 = reader
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
        .await
        .expect("read perennial_task_runs")
        .get(0);
    let pass_pool = Arc::clone(&core);
    let pass = tokio::spawn(async move {
        drop_expired_ranges(&pass_pool, StatementLog::Off, &DropOptions::default()).await
    });
    wait_for_a_waiting_detach(&pool).await;
    assert!(
        !ddl_lock_is_free(pool.url(), parent.as_str()).await,
        "the detach holds the lock of its parent while it waits"
    );

    pass.abort();
    assert!(pass
        .await
        .expect_err("the pass is cancelled")
        .is_cancelled());
    reader
        .batch_execute("COMMIT")
        .await
        .expect("end the reader");
    drop(reader);

    let mut freed = false;
    for _ in 0..200 {
        if ddl_lock_is_free(pool.url(), parent.as_str()).await {
            freed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(freed, "the cancelled detach released its session lock");
    core.close();
}

/// After a coverage pass, a close pass, a drop pass and an analyze pass that
/// all did work, no advisory lock of the database is held and no session is
/// idle in a transaction.
#[tokio::test]
async fn the_maintenance_passes_leave_no_advisory_lock_and_no_open_transaction() {
    let fx = TaskSendFixture::new().await;
    init_feed_counter(&fx).await;
    fx.advance_clock(3 * DAY).await;
    let covered =
        ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass");
    assert!(covered.leaves_attached >= 1, "{covered:?}");
    let closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("a close pass");
    assert!(closed.closed_count() >= 1, "{closed:?}");
    fx.advance_clock(15 * DAY).await;
    let dropped = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a drop pass");
    assert!(!dropped.fact_outcomes.is_empty(), "{dropped:?}");
    let analyzed =
        analyze_grown_open_leaves(&fx.core, StatementLog::Off, &AnalyzeOptions::default())
            .await
            .expect("an analyze pass");
    assert!(analyzed.candidates_inspected >= 1, "{analyzed:?}");

    let advisory_locks: i64 = sql::query_scalar(
        "SELECT count(*) FROM pg_locks \
         WHERE locktype = 'advisory' \
           AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("count the advisory locks");
    let open_transactions: i64 = sql::query_scalar(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE datname = current_database() AND state LIKE 'idle in transaction%'",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("count the open transactions");
    assert_eq!(advisory_locks, 0);
    assert_eq!(open_transactions, 0);
}

/// A coverage pass records the class that fails, with the relation in the
/// cause, and covers the classes before and after it in the same pass. The
/// pass after the cause is removed covers the failed class too.
#[tokio::test]
async fn a_coverage_pass_records_the_failing_class_and_covers_the_classes_after_it() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    for class in 1..=3 {
        register_period_class(&pool, class, 1, class, 1).await;
    }
    let table = TASK_FACT_TABLES[0].table_name;
    let failing_partition = class_partition_name(table, 2).unwrap();
    sql::query(&format!(
        "CREATE TABLE perennial.{failing_partition} (stray int)"
    ))
    .execute(&pool)
    .await
    .expect("make an unattached table with the name of a class partition");

    let report = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("a failing class is contained");

    let [failure] = report.failures.as_slice() else {
        panic!("one failed unit expected: {:?}", report.failures);
    };
    assert_eq!(
        failure.unit,
        PartitionUnit::ClassPartition {
            retention_class_id: 2,
            table_name: table
        }
    );
    assert!(
        failure
            .error
            .to_string()
            .contains(failing_partition.as_str()),
        "{failure:?}"
    );
    assert!(relation_exists(&pool, class_partition_name(table, 1).unwrap().as_str()).await);
    assert!(relation_exists(&pool, class_partition_name(table, 3).unwrap().as_str()).await);

    sql::query(&format!("DROP TABLE perennial.{failing_partition}"))
        .execute(&pool)
        .await
        .expect("remove the cause");
    let later = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("the next coverage pass");
    assert_eq!(later.classes_inspected, 3);
    assert!(later.failures.is_empty(), "{:?}", later.failures);
    assert!(relation_exists(&pool, failing_partition.as_str()).await);
    core.close();
}

/// A pass that finds everything in place reads the date, the classes, the attached partitions,
/// the ranges and the state of the feed, one statement each. Then one transaction asks for a
/// feed leaf: `BEGIN`, the lock, the question, `COMMIT`. More classes add no statement.
#[tokio::test]
async fn a_coverage_pass_with_nothing_to_make_takes_nine_statements_for_any_number_of_classes() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    let cover = || async {
        ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass")
    };
    register_period_class(&pool, 1, 1, 7, 1).await;
    for classes_more in [0, 1, 2] {
        match classes_more {
            0 => {}
            1 => register_period_class(&pool, 2, 2, 7, 1).await,
            _ => register_forever_class(&pool, 3, 1).await,
        }
        let made = cover().await;
        assert!(made.class_partitions_created > 0, "{made:?}");
        let before = core.statements_sent();
        let idle = cover().await;
        assert_eq!(core.statements_sent() - before, 9, "{idle:?}");
        assert_eq!(
            (idle.class_partitions_created, idle.leaves_attached),
            (0, 0)
        );
        assert!(idle.leaves_already_attached > 0 && idle.failures.is_empty());
    }
    core.close();
}

/// The one read of a pass hides no missing part: a leaf that went away is made again, and so
/// is the range row of a window whose leaves all stand.
#[tokio::test]
async fn a_coverage_pass_makes_the_one_leaf_and_the_one_range_row_that_are_missing() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 7, 1).await;
    let cover = || async {
        ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass")
    };
    let first = cover().await;
    assert!(first.ranges_recorded > 1, "{first:?}");
    let today = db_today_utc(&pool).await;
    let leaf = period_leaf_name(TASK_FACT_TABLES[0].table_name, 1, today).unwrap();
    sql::query(&format!("DROP TABLE perennial.{leaf}"))
        .execute(&pool)
        .await
        .expect("drop one leaf");
    let again = cover().await;
    assert_eq!((again.leaves_attached, again.ranges_recorded), (1, 0));
    assert!(relation_exists(&pool, leaf.as_str()).await);

    sql::query("DELETE FROM perennial.perennial_partition_ranges WHERE lower_id = $1")
        .bind(boundary_uuid(today))
        .execute(&pool)
        .await
        .expect("remove one range row");
    let again = cover().await;
    assert_eq!((again.leaves_attached, again.ranges_recorded), (0, 1));
    core.close();
}

/// A sub-step that fails as a whole (the drop refuses its options) is
/// recorded, and the sub-steps before and after it run: each keeps its own
/// report.
#[tokio::test]
async fn a_maintenance_pass_runs_the_sub_steps_after_a_failed_one() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    let refused_drop = DropOptions {
        detach_lock_timeout_micros: 0,
        ..DropOptions::default()
    };

    let report = run_partition_maintenance_pass(
        &core,
        StatementLog::Off,
        &CoverageOptions::default(),
        &CloseOptions::default(),
        &refused_drop,
        &AnalyzeOptions::default(),
    )
    .await
    .expect("a failed sub-step is contained");

    let crate::history::outcomes::SubStepOutcome::Failed(drop_error) = &report.drop else {
        panic!("expected drop sub-step to fail: {:?}", report.drop);
    };
    assert!(
        matches!(drop_error, HistoryError::ReadContract(breach)
            if breach.subject() == "the lock wait of a partition detach"),
        "{drop_error:?}"
    );
    let coverage = report.coverage.expect_done();
    assert_eq!(coverage.classes_inspected, 1);
    assert!(coverage.failures.is_empty());
    let analyze = report.analyze.expect_done();
    assert!(analyze.candidates_inspected >= 1, "{analyze:?}");
    core.close();
}

/// A leaf that another session holds is a refusal that the pass carries on
/// from: the class after it is covered in the same pass.
#[tokio::test]
async fn a_leaf_held_by_another_session_does_not_stop_the_classes_after_it() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    register_period_class(&pool, 2, 1, 2, 1).await;
    let today = db_today_utc(&pool).await;
    let (lower_date, _upper) = *aligned_ranges_ahead(today, 1, 2).last().expect("a window");
    let table = TASK_FACT_TABLES[0].table_name;
    let held_leaf = period_leaf_name(table, 1, lower_date).unwrap();
    let later_leaf = period_leaf_name(table, 2, lower_date).unwrap();
    let holder = hold_ddl_lock(pool.url(), held_leaf.as_str()).await;

    let report = ensure_partition_coverage(&core, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("a coverage pass");

    assert!(report.units_held_by_another_worker >= 1, "{report:?}");
    assert!(!relation_exists(&pool, held_leaf.as_str()).await);
    assert!(relation_exists(&pool, later_leaf.as_str()).await);
    release_ddl_lock(holder, held_leaf.as_str()).await;
    core.close();
}

/// A drop pass records the range whose drop fails and drops the range after
/// it in the same pass. The failed range keeps its leaves (its drop
/// transaction rolled back) and stays a candidate: the pass after the cause is
/// removed drops it.
#[tokio::test]
async fn a_drop_pass_records_the_failing_range_and_drops_the_range_after_it() {
    let pool = crate::test_support::migrated_pool().await;
    let core = session_core_pool_for_test_url(pool.url(), 4);
    register_period_class(&pool, 1, 1, 1, 1).await;
    let older =
        expired_closed_task_range(&pool, &core, 1, Utc::now() - ChronoDuration::days(6)).await;
    let newer =
        expired_closed_task_range(&pool, &core, 1, Utc::now() - ChronoDuration::days(5)).await;
    let table = TASK_FACT_TABLES[0].table_name;
    let older_leaf = period_leaf_name(table, 1, older.lower_date).unwrap();
    sql::query(&format!(
        "CREATE VIEW perennial.leaf_reader AS SELECT * FROM perennial.{older_leaf}"
    ))
    .execute(&pool)
    .await
    .expect("make a view that blocks the drop of a leaf");

    let report = drop_expired_ranges(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("a blocked range is contained");

    let [failure] = report.failures.as_slice() else {
        panic!("one failed unit expected: {:?}", report.failures);
    };
    assert_eq!(
        failure.unit,
        PartitionUnit::Range {
            range_id: older.range_id,
            retention_class_id: 1
        }
    );
    assert_eq!(report.fact_outcomes.len(), 1, "{report:?}");
    assert_eq!(state_of_range(&pool, older.range_id).await, 3);
    assert_eq!(state_of_range(&pool, newer.range_id).await, 4);
    assert!(relation_exists(&pool, older_leaf.as_str()).await);

    sql::query("DROP VIEW perennial.leaf_reader")
        .execute(&pool)
        .await
        .expect("remove the cause");
    let later = drop_expired_ranges(&core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("the next drop pass");
    assert!(later.failures.is_empty(), "{:?}", later.failures);
    assert_eq!(later.fact_outcomes.len(), 1, "{later:?}");
    assert_eq!(state_of_range(&pool, older.range_id).await, 4);
    core.close();
}

/// Deterministic test: while another session holds a leaf's DDL lock, the boot
/// coverage pass waits on the server advisory lock (`pg_locks` confirms it is
/// waiting). Once that session creates and attaches the leaf and releases the
/// lock, the boot pass re-reads the attach state and writes the window's range
/// row.
#[tokio::test]
async fn boot_coverage_waits_for_a_held_leaf_and_writes_the_range_row_after_the_holder_attaches() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    fx.advance_clock(3 * DAY).await;
    let today = db_today_utc(&fx.pool).await;
    let (lower_date, upper_date) = *aligned_ranges_ahead(today, 1, 2).last().expect("a window");
    let spec = TASK_FACT_TABLES[0];
    let leaf = period_leaf_name(spec.table_name, class, lower_date).expect("a leaf name");
    let plan = crate::history::ddl::runtime_names::build_leaf_attach_plan(
        spec, class, lower_date, upper_date,
    )
    .expect("leaf attach plan");
    let holder = hold_ddl_lock(fx.pool.url(), leaf.as_str()).await;

    let boot_core = Arc::new(session_core_pool_for_test_url(fx.pool.url(), 4));
    let pass_core = Arc::clone(&boot_core);
    let task = tokio::spawn(async move {
        ensure_partition_coverage_at_boot(
            &pass_core,
            StatementLog::Off,
            &CoverageOptions::default(),
        )
        .await
    });

    // Wait deterministically until the boot pass is actually blocked on the
    // server advisory lock in `pg_locks`.
    let wait_start = Instant::now();
    loop {
        let waiting: i64 = sql::query_scalar(
            "SELECT count(*) FROM pg_locks \
             WHERE locktype = 'advisory' AND NOT granted AND classid = $1::integer::oid",
        )
        .bind(LOCK_NS_PARTITION_DDL)
        .fetch_one(&fx.pool)
        .await
        .expect("check pg_locks");
        if waiting >= 1 {
            break;
        }
        assert!(
            wait_start.elapsed() < Duration::from_secs(10),
            "boot pass did not block on the advisory lock of {leaf}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Attach the leaf on the holder session, then release the advisory lock.
    for ddl in [
        &plan.create_plain,
        &plan.add_check,
        &plan.attach,
        &plan.drop_check,
    ] {
        holder
            .batch_execute(&ddl.sql())
            .await
            .expect("holder attaches the leaf");
    }
    let released: bool = holder
        .query_one(
            "SELECT pg_advisory_unlock($1::integer, hashtext($2::text))",
            &[&LOCK_NS_PARTITION_DDL, &leaf.as_str()],
        )
        .await
        .expect("release advisory lock")
        .get(0);
    assert!(released);

    let report = task
        .await
        .expect("boot coverage task join")
        .expect("boot coverage pass");
    assert_eq!(report.units_held_by_another_worker, 0, "{report:?}");
    assert_eq!(report.units_wait_timed_out, 0, "{report:?}");
    assert!(report.failures.is_empty(), "{report:?}");
    let rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 AND lower_id = $2",
    )
    .bind(class)
    .bind(boundary_uuid(lower_date))
    .fetch_one(&fx.pool)
    .await
    .expect("count range rows");
    assert_eq!(
        rows, 1,
        "range row must be written once the holder attached the leaf"
    );
    drop(holder);
    boot_core.close();
}

/// Deterministic deadline test: when another session holds a leaf's DDL lock
/// past the boot work deadline (`pool_timeout_seconds = 1` on a `NoLoops`
/// pool), the boot pass returns `units_wait_timed_out >= 1` without writing
/// the leaf or the range row; once released, the next pass finishes both.
#[tokio::test]
async fn boot_coverage_reports_wait_timed_out_when_the_holder_exceeds_the_boot_deadline() {
    let fx = TaskSendFixture::new().await;
    let class = fx.period_14d_class;
    fx.advance_clock(3 * DAY).await;
    let today = db_today_utc(&fx.pool).await;
    let (lower_date, _upper_date) = *aligned_ranges_ahead(today, 1, 2).last().expect("a window");
    let leaf =
        period_leaf_name(TASK_FACT_TABLES[0].table_name, class, lower_date).expect("a leaf name");
    let holder = hold_ddl_lock(fx.pool.url(), leaf.as_str()).await;

    let short_core =
        crate::broker::pools::session_core_pool_for_test_url_with_timeout(fx.pool.url(), 4, 1);
    let report = ensure_partition_coverage_at_boot(
        &short_core,
        StatementLog::Off,
        &CoverageOptions::default(),
    )
    .await
    .expect("boot coverage pass");
    assert!(report.units_wait_timed_out >= 1, "{report:?}");
    assert_eq!(report.units_held_by_another_worker, 0, "{report:?}");
    assert!(!relation_exists(&fx.pool, leaf.as_str()).await);
    let rows: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 AND lower_id = $2",
    )
    .bind(class)
    .bind(boundary_uuid(lower_date))
    .fetch_one(&fx.pool)
    .await
    .expect("count range rows");
    assert_eq!(rows, 0, "no range row before every leaf is attached");

    drop(holder);
    let later = ensure_partition_coverage_at_boot(
        &short_core,
        StatementLog::Off,
        &CoverageOptions::default(),
    )
    .await
    .expect("next boot coverage pass");
    assert_eq!(later.units_wait_timed_out, 0, "{later:?}");
    assert!(relation_exists(&fx.pool, leaf.as_str()).await);
    let rows_after: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 AND lower_id = $2",
    )
    .bind(class)
    .bind(boundary_uuid(lower_date))
    .fetch_one(&fx.pool)
    .await
    .expect("count range rows after release");
    assert_eq!(rows_after, 1);
    short_core.close();
}
