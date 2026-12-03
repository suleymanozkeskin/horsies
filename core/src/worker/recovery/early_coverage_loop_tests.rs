//! The early coverage pass in the reaper loop, on the test database: a wake
//! runs one coverage pass long before the periodic one, the spacing makes
//! many wakes one pass, and the pass runs while another worker holds the
//! reaper gate.
//!
//! The reaper of these tests runs its periodic pass every 600 s and its
//! periodic coverage every 3600 s, so within the waits of a test only an
//! early pass can create a dropped leaf again.

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::early_coverage::EarlyCoverageWake;
use super::{advisory_key_reaper, new_reaper_health, spawn_reaper, ReaperHealth};
use crate::core::config::recovery::RecoveryConfig;
use crate::core::config::retention::RetentionConfig;
use crate::test_support::sql::{self, TestPool};

/// How long a test waits for a coverage pass that must come.
const PASS_WAIT_BOUND: Duration = Duration::from_secs(30);

/// How often a test reads the health and the catalog.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How long a test sends wakes, or waits, to show that no pass comes: less
/// than the spacing after a pass that a request follows (twice the first
/// spacing, 10 s).
const QUIET_WINDOW: Duration = Duration::from_secs(3);

/// The gap between two wakes of the quiet window.
const WAKE_GAP: Duration = Duration::from_millis(50);

/// A reaper whose periodic pass and periodic coverage are far away
/// (600 s, 3600 s), and whose passes touch no task row.
fn far_periodic_configs() -> (RecoveryConfig, RetentionConfig) {
    let recovery = RecoveryConfig {
        check_interval_ms: 600_000,
        requeue_stale_claimed: false,
        fail_stale_running: false,
        terminate_orphaned_workflow_tasks: false,
        ..RecoveryConfig::default()
    };
    let retention = RetentionConfig {
        partition_maintenance_interval_seconds: 3_600,
        ..RetentionConfig::default()
    };
    (recovery, retention)
}

/// A started reaper loop on `pool` with the wake `wake`.
struct RunningReaper {
    health: ReaperHealth,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl RunningReaper {
    fn start(pool: &TestPool, wake: &EarlyCoverageWake) -> RunningReaper {
        let (recovery, retention) = far_periodic_configs();
        let health = new_reaper_health();
        let cancel = CancellationToken::new();
        let task = spawn_reaper(
            Arc::new(crate::broker::PostgresBroker::from_test_url(
                pool.url(),
                crate::ClientFamily::Rust,
            )),
            crate::test_support::child_specs::no_child_specs(),
            recovery,
            retention,
            Arc::clone(&health),
            crate::telemetry::worker::WorkerTelemetry::Off,
            wake.clone(),
            cancel.clone(),
        );
        RunningReaper {
            health,
            cancel,
            task,
        }
    }

    /// Whether a coverage pass wrote its health since the last
    /// [`RunningReaper::forget_coverage`].
    async fn coverage_written(&self) -> Option<serde_json::Value> {
        self.health.read().await.partition_coverage.clone()
    }

    async fn forget_coverage(&self) {
        self.health.write().await.partition_coverage = None;
    }

    /// Wait at most [`PASS_WAIT_BOUND`] for a coverage pass to write its
    /// health.
    async fn wait_for_coverage(&self) -> Option<serde_json::Value> {
        tokio::time::timeout(PASS_WAIT_BOUND, async {
            loop {
                if let Some(coverage) = self.coverage_written().await {
                    return coverage;
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .ok()
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.task.await.expect("the reaper loop ends");
    }
}

/// The name of tomorrow's leaf of the default class.
async fn tomorrows_leaf(pool: &TestPool) -> String {
    sql::query_scalar(
        "SELECT horsies_history_leaf_name('standard_30d', \
         date_trunc('day', now(), 'UTC') + interval '1 day')",
    )
    .fetch_one(pool)
    .await
    .expect("the name of tomorrow's leaf")
}

async fn leaf_exists(pool: &TestPool, leaf: &str) -> bool {
    sql::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(leaf)
        .fetch_one(pool)
        .await
        .expect("read the relation")
}

async fn drop_leaf(pool: &TestPool, leaf: &str) {
    sql::query(&format!("DROP TABLE {leaf}"))
        .execute(pool)
        .await
        .expect("drop the leaf out of band");
}

async fn loss_rows(pool: &TestPool, leaf: &str) -> i64 {
    sql::query_scalar("SELECT count(*) FROM horsies_task_history_leaf_losses WHERE leaf_name = $1")
        .bind(leaf)
        .fetch_one(pool)
        .await
        .expect("count the loss rows")
}

/// A started reaper after its first pass, then tomorrow's leaf dropped out
/// of band and one wake: one early pass creates the leaf again, long before
/// the periodic coverage. Returns the reaper and the leaf.
async fn reaper_after_one_early_pass(
    pool: &TestPool,
    wake: &EarlyCoverageWake,
) -> (RunningReaper, String) {
    let reaper = RunningReaper::start(pool, wake);
    assert!(
        reaper.wait_for_coverage().await.is_some(),
        "setup failed: the first reaper pass wrote no coverage health"
    );
    reaper.forget_coverage().await;
    let leaf = tomorrows_leaf(pool).await;
    drop_leaf(pool, &leaf).await;

    wake.request();

    let coverage = reaper
        .wait_for_coverage()
        .await
        .expect("one wake ran no early coverage pass");
    assert_eq!(coverage["state"], "ensured", "{coverage}");
    assert_eq!(
        coverage["recreated_lost_leaves"],
        serde_json::json!([leaf]),
        "{coverage}"
    );
    (reaper, leaf)
}

/// One wake (an end write refused with `55H01`) runs one coverage pass at
/// once, outside the periodic schedule: the dropped leaf is created again,
/// one loss row records it, and the pass writes the coverage health.
#[tokio::test]
async fn a_wake_runs_an_early_coverage_pass_that_creates_the_dropped_leaf_again() {
    let pool = crate::test_support::migrated_pool().await;
    let wake = EarlyCoverageWake::new();

    let (reaper, leaf) = reaper_after_one_early_pass(&pool, &wake).await;

    assert!(leaf_exists(&pool, &leaf).await);
    assert_eq!(loss_rows(&pool, &leaf).await, 1);
    reaper.stop().await;
}

/// Wakes that keep coming after an early pass (60 wakes in 3 s, as every
/// end write of a busy worker meets the refusal) run no second pass inside
/// the spacing: the spacing after a pass that a request follows is twice
/// the first spacing.
#[tokio::test]
async fn wakes_inside_the_spacing_run_no_second_early_pass() {
    let pool = crate::test_support::migrated_pool().await;
    let wake = EarlyCoverageWake::new();
    let (reaper, _leaf) = reaper_after_one_early_pass(&pool, &wake).await;
    reaper.forget_coverage().await;

    let wakes = async {
        let mut sent = 0_u32;
        let until = tokio::time::Instant::now() + QUIET_WINDOW;
        while tokio::time::Instant::now() < until {
            wake.request();
            sent += 1;
            tokio::time::sleep(WAKE_GAP).await;
        }
        sent
    };
    let sent = wakes.await;

    assert!(sent >= 50, "the test sent {sent} wakes");
    assert_eq!(
        reaper.coverage_written().await,
        None,
        "a second early pass ran inside the spacing"
    );
    reaper.stop().await;
}

/// The early pass runs outside the reaper gate: while another session holds
/// the gate, the reaper runs no pass (the dropped leaf stays missing), and
/// a wake still runs the coverage pass that creates the leaf again.
#[tokio::test]
async fn the_early_pass_runs_while_another_session_holds_the_reaper_gate() {
    let pool = crate::test_support::migrated_pool().await;
    let mut holder = pool.begin().await.expect("begin the holder");
    let taken: bool = sql::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(advisory_key_reaper())
        .fetch_one(&mut *holder)
        .await
        .expect("take the reaper gate");
    assert!(taken, "setup: the holder takes the reaper gate");
    let leaf = tomorrows_leaf(&pool).await;
    drop_leaf(&pool, &leaf).await;
    let wake = EarlyCoverageWake::new();
    let reaper = RunningReaper::start(&pool, &wake);

    tokio::time::sleep(QUIET_WINDOW).await;
    let missing_under_the_gate = !leaf_exists(&pool, &leaf).await;
    wake.request();
    let coverage = reaper.wait_for_coverage().await;
    holder.rollback().await.expect("release the reaper gate");
    reaper.stop().await;

    assert!(
        missing_under_the_gate,
        "setup failed: a reaper pass ran while another session held the gate"
    );
    let coverage = coverage.expect("the wake ran no coverage pass while the gate was held");
    assert_eq!(
        coverage["recreated_lost_leaves"],
        serde_json::json!([leaf]),
        "{coverage}"
    );
    assert!(leaf_exists(&pool, &leaf).await);
}
