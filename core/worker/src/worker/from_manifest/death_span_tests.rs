//! Tests of the time from the death of a worker to the end of the attempt
//! that it began: the declaration and the reap of a serving worker follow the
//! death span of the recovery config, not the check interval. The dead worker
//! is a registered row that holds a begun attempt and whose beat count the
//! test advances once a second, then stops advancing; the serving worker is
//! the real worker of the manifest.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::json;
use uuid::Uuid;

use super::loss_tests::{
    attempt_route_of, pause_the_default_queue, register_lost_worker, send_attempts_when_open,
    LOST_WORKER_CLAIM_LEASE,
};
use super::own_stop_served_tests::until_serving;
use super::serve_tests::RunningWorker;
use super::tests::{
    definitions, ended_run, registered_class, until, worker_document_on, BOOT_WAIT,
};
use crate::worker::executor::slots::scripted::child_answering_every_run;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::config::recovery::RecoveryConfig;
use perennial_core_model::core::worker_liveness::WorkerLivenessTiming;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, BeginAttemptItem, BeginAttemptOutcome,
    ClaimAttemptsRequest, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::TestDatabase;

/// The recovery config of the live test that found the long wait: a claim
/// lease of 3 s, a beat every second, a self-stop after 3 s and a margin of
/// 1 s. Its check interval is the default, 30 s.
fn short_timing_recovery() -> RecoveryConfig {
    RecoveryConfig {
        claim_lease_micros: 3_000_000,
        beat_interval_micros: 1_000_000,
        self_stop_after_micros: 3_000_000,
        liveness_margin_micros: 1_000_000,
        ..RecoveryConfig::default()
    }
}

/// The settle span that a worker of [`short_timing_recovery`] registers.
fn short_settle_span() -> Duration {
    WorkerLivenessTiming::from_recovery_config(&short_timing_recovery())
        .expect("a valid timing")
        .settle_span()
}

/// A beat every 8 s: the regular recovery turns are far apart.
fn slow_beat_recovery() -> RecoveryConfig {
    RecoveryConfig {
        beat_interval_micros: 8_000_000,
        self_stop_after_micros: 24_000_000,
        liveness_margin_micros: 1_000_000,
        ..RecoveryConfig::default()
    }
}

/// The manifest of a worker of `recovery` whose child idles.
fn manifest_with(
    recovery: &RecoveryConfig,
    database: &TestDatabase,
    pid_file: &Path,
) -> perennial_core_model::worker_manifest::WorkerManifest {
    let mut document = worker_document_on(database.url(), &child_answering_every_run(pid_file, 7));
    document["recovery"]["claim_lease_micros"] = json!(recovery.claim_lease_micros);
    document["recovery"]["beat_interval_micros"] = json!(recovery.beat_interval_micros);
    document["recovery"]["self_stop_after_micros"] = json!(recovery.self_stop_after_micros);
    document["recovery"]["liveness_margin_micros"] = json!(recovery.liveness_margin_micros);
    parsed(&document)
}

/// Seconds that the test advances the beat count of the dead worker after the
/// serving worker took its first snapshot: the serving worker reads the
/// count change at each of its recovery wakes.
const BEATS_UNDER_OBSERVATION: u32 = 3;

/// What the lost worker is when the serving worker boots.
#[derive(Clone, Copy)]
enum LostWorker {
    /// Alive: it beats until the test stops it.
    Beats,
    /// Declared dead already, with this settle span.
    DeclaredDead { settle_span: Duration },
}

/// The scene: a serving worker, and a registered worker that holds a begun
/// attempt of `run`.
struct Scene {
    database: TestDatabase,
    pool: CorePool,
    serving: RunningWorker,
    lost_worker_id: i32,
    run: Uuid,
    _directory: TestDir,
}

/// A worker that served and stopped (it registers the app and opens the
/// partitions), a run sent to the default queue while it is paused, a
/// registered worker that claims and begins the run, and a serving worker
/// of `recovery` that boots after both.
async fn scene_with_a_begun_attempt(recovery: &RecoveryConfig, lost: LostWorker) -> Scene {
    let database = TestDatabase::create_empty().await;
    let directory = TestDir::new();
    let first = RunningWorker::start(
        manifest_with(recovery, &database, Path::new(&directory.file("first.pid"))),
        definitions(),
    );
    let class = registered_class(&database).await;
    until_serving(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    pause_the_default_queue(&database, true).await;
    let run =
        send_attempts_when_open(&pool, super::tests::TASK_NAME, class, br#"{"n":1}"#, 1).await;
    let _first_stopped = first.stop().await;
    pause_the_default_queue(&database, false).await;
    let lost_worker_id = register_lost_worker(&database).await;
    perennial_core_store::test_support::set_death_spans(
        database.url(),
        Duration::from_micros(recovery.death_span_micros()),
    )
    .await;
    begin_the_run_on(&database, &pool, lost_worker_id, run).await;
    match lost {
        LostWorker::Beats => {
            perennial_core_store::test_support::set_settle_spans(
                database.url(),
                short_settle_span(),
            )
            .await;
        }
        LostWorker::DeclaredDead { settle_span } => {
            perennial_core_store::test_support::set_settle_spans(database.url(), settle_span).await;
            declare_dead(&database, lost_worker_id).await;
        }
    }
    let serving = RunningWorker::start(
        manifest_with(
            recovery,
            &database,
            Path::new(&directory.file("serving.pid")),
        ),
        definitions(),
    );
    Scene {
        database,
        pool,
        serving,
        lost_worker_id,
        run,
        _directory: directory,
    }
}

/// The registered worker `worker_id` claims and begins `run`.
async fn begin_the_run_on(database: &TestDatabase, pool: &CorePool, worker_id: i32, run: Uuid) {
    let request = ClaimAttemptsRequest {
        registration: registration_of(pool, worker_id).await,
        routes: vec![attempt_route_of(database, run).await],
        limit: ClaimLimit::from_constant(1),
        lease: LOST_WORKER_CLAIM_LEASE,
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_attempts(pool, StatementLog::Off, &request)
        .await
        .expect("claim the run");
    let row = claimed
        .claimed
        .iter()
        .find(|row| row.task_run_id == run)
        .expect("the registered worker claimed the run");
    let items = [BeginAttemptItem::from_claimed(row, None)];
    let begun = begin_attempt_batch(
        pool,
        StatementLog::Off,
        worker_id,
        &items,
        NoticeDrain::LeaveInOutbox,
    )
    .await
    .expect("begin the run");
    assert!(
        matches!(
            begun.outcomes.get(&run),
            Some(BeginAttemptOutcome::Begun { .. })
        ),
        "the registered worker began the run"
    );
}

/// Writes the declaration of the death of worker `worker_id`.
async fn declare_dead(database: &TestDatabase, worker_id: i32) {
    let declared = database
        .client()
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1 AND dead_at IS NULL",
            &[&worker_id],
        )
        .await
        .expect("declare the worker dead");
    assert_eq!(declared, 1, "the worker row was live");
}

/// Waits until a worker after `lost_worker_id` took a snapshot: its recovery
/// loop runs from then on.
async fn until_the_serving_worker_takes_a_snapshot(scene: &Scene) {
    until(
        "the serving worker takes its first snapshot",
        BOOT_WAIT,
        || async {
            scene
                .database
                .client()
                .query_one(
                    "SELECT count(*) FROM perennial.perennial_worker_states WHERE worker_id > $1",
                    &[&scene.lost_worker_id],
                )
                .await
                .expect("read the snapshots")
                .get::<_, i64>(0)
                > 0
        },
    )
    .await;
}

/// Advances the beat count of worker `worker_id` once, as a beat does.
async fn beat_once(database: &TestDatabase, worker_id: i32) {
    let beat = database
        .client()
        .execute(
            "UPDATE perennial.perennial_workers \
             SET beat_count = beat_count + 1, alive_at = perennial.perennial_now() \
             WHERE worker_id = $1 AND dead_at IS NULL",
            &[&worker_id],
        )
        .await
        .expect("beat");
    assert_eq!(beat, 1, "the worker row is live");
}

/// Advances the beat count once a second until the serving worker took its
/// first snapshot (its recovery loop runs from then on), then
/// [`BEATS_UNDER_OBSERVATION`] times more. Returns the instant of the last
/// beat: the instant of the death.
async fn beat_while_the_serving_worker_observes(scene: &Scene) -> Instant {
    until(
        "the serving worker takes its first snapshot",
        BOOT_WAIT,
        || async {
            beat_once(&scene.database, scene.lost_worker_id).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            scene
                .database
                .client()
                .query_one(
                    "SELECT count(*) FROM perennial.perennial_worker_states WHERE worker_id > $1",
                    &[&scene.lost_worker_id],
                )
                .await
                .expect("read the snapshots")
                .get::<_, i64>(0)
                > 0
        },
    )
    .await;
    for _ in 0..BEATS_UNDER_OBSERVATION {
        beat_once(&scene.database, scene.lost_worker_id).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    beat_once(&scene.database, scene.lost_worker_id).await;
    Instant::now()
}

/// The ticks of the recovery loop that the bound allows after the death span
/// and the settle span: a recovery turn runs at each beat interval, a
/// declaration waits for the first turn after the death span, and the end of the
/// attempt waits for the first turn after the settle span.
const TICKS_AFTER_BOTH_SPANS: u32 = 4;

/// The time that the engine itself needs after the last tick: the reap, the
/// end write and the poll of the test.
const WRITE_AND_POLL_ALLOWANCE: Duration = Duration::from_secs(3);

/// The attempt that a dead worker began ends after the death span and the settle
/// span of the config, and before both plus a few ticks of the beat interval: no
/// step waits for the check interval (30 s). The end is never earlier than both
/// spans after the last beat, so a worker that still runs has the settle span to
/// learn of its death and to end its children.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_attempt_of_a_dead_worker_ends_within_the_death_span_and_a_few_beat_intervals() {
    let scene = scene_with_a_begun_attempt(&short_timing_recovery(), LostWorker::Beats).await;
    let recovery = short_timing_recovery();
    let death_span = Duration::from_micros(recovery.death_span_micros());
    assert_eq!(death_span, Duration::from_secs(10));
    let settle_span = short_settle_span();
    assert_eq!(settle_span, Duration::from_secs(6));
    let both_spans = death_span + settle_span;
    let dead_since = beat_while_the_serving_worker_observes(&scene).await;
    let bound = both_spans
        + Duration::from_micros(recovery.beat_interval_micros) * TICKS_AFTER_BOTH_SPANS
        + WRITE_AND_POLL_ALLOWANCE;
    let waited = tokio::time::timeout(bound, ended_run(&scene.pool, scene.run)).await;
    let ended_after = dead_since.elapsed();
    let record = waited.unwrap_or_else(|_| {
        panic!(
            "the attempt of the dead worker did not end within {bound:?} of its last beat \
             (death span and settle span {both_spans:?}, beat interval {:?})",
            Duration::from_micros(recovery.beat_interval_micros)
        )
    });
    println!("the attempt of the dead worker ended {ended_after:?} after its last beat (death span and settle span {both_spans:?})");
    assert_eq!(record.outcome, RunEndKind::Failed);
    assert!(
        ended_after >= both_spans,
        "the attempt ended {ended_after:?} after the last beat of its worker: before the death span and the settle span {both_spans:?}"
    );
    let row = scene
        .database
        .client()
        .query_one(
            "SELECT dead_at IS NOT NULL, stopped_at IS NULL FROM perennial.perennial_workers \
             WHERE worker_id = $1",
            &[&scene.lost_worker_id],
        )
        .await
        .expect("read the row of the dead worker");
    assert!(
        row.get::<_, bool>(0) && row.get::<_, bool>(1),
        "a worker that held a begun attempt when it died is declared dead, not stopped"
    );
    let _stopped = scene.serving.stop().await;
    scene.pool.close();
    scene.database.drop().await;
}

/// A worker serves under a number that a lost registration had before, and the database
/// shows an attempt that the process of that registration began. The regular look of the
/// living worker ends it: the first look comes one death span after the start, and the
/// second one, which confirms it, one kill wait later. Nothing waits for the end of the
/// worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_living_worker_ends_the_attempt_that_another_process_left_under_its_number() {
    let recovery = short_timing_recovery();
    let timing = WorkerLivenessTiming::from_recovery_config(&recovery).expect("a valid timing");
    let scene = scene_with_a_begun_attempt(&recovery, LostWorker::Beats).await;
    until_the_serving_worker_takes_a_snapshot(&scene).await;
    let given: i32 = scene
        .database
        .client()
        .query_one(
            "UPDATE perennial.perennial_attempt_queue \
             SET worker_id = (SELECT max(worker_id) FROM perennial.perennial_workers) \
             WHERE task_run_id = $1 RETURNING worker_id",
            &[&scene.run],
        )
        .await
        .expect("the attempt names the number of the serving worker")
        .get(0);
    assert_ne!(given, scene.lost_worker_id);

    let bound = timing.death_span() * 2
        + timing.beat_interval.max(timing.child_kill_wait)
        + WRITE_AND_POLL_ALLOWANCE;
    let record = tokio::time::timeout(bound, ended_run(&scene.pool, scene.run))
        .await
        .unwrap_or_else(|_| panic!("the attempt did not end within {bound:?}"));

    assert_eq!(record.outcome, RunEndKind::Failed);
    let lives: bool = scene
        .database
        .client()
        .query_one(
            "SELECT dead_at IS NULL AND stopped_at IS NULL \
             FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&given],
        )
        .await
        .expect("the row of the serving worker")
        .get(0);
    assert!(lives, "the worker that ended the attempt lives on");
    let _stopped = scene.serving.stop().await;
    scene.pool.close();
    scene.database.drop().await;
}

/// Takes the registration of worker `worker_id` away and gives its number to the next
/// process that registers, as a failover does that lost the registration.
async fn lose_the_registration(database: &TestDatabase, worker_id: i32) {
    database
        .client()
        .batch_execute(&format!(
            "BEGIN; \
             SET LOCAL session_replication_role = replica; \
             DELETE FROM perennial.perennial_worker_workflow_versions WHERE worker_id = {worker_id}; \
             DELETE FROM perennial.perennial_workers WHERE worker_id = {worker_id}; \
             SELECT setval('perennial.perennial_worker_id', {worker_id}, false); \
             COMMIT"
        ))
        .await
        .expect("lose the registration");
}

/// The number and the start time of the newest live worker.
async fn newest_worker(database: &TestDatabase) -> Option<(i32, chrono::DateTime<chrono::Utc>)> {
    database
        .client()
        .query_opt(
            "SELECT worker_id, booted_at FROM perennial.perennial_workers \
             WHERE dead_at IS NULL AND stopped_at IS NULL ORDER BY booted_at DESC LIMIT 1",
            &[],
        )
        .await
        .expect("read the workers")
        .map(|row| (row.get(0), row.get(1)))
}

/// Two real workers with one number: a failover lost the registration of the first one,
/// and the second one got its number. The first one stops itself at its next beat. Its end
/// changes nothing for the second one, which lives on and runs a task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_workers_with_one_number_the_one_with_the_lost_registration_stops_itself() {
    let recovery = slow_beat_recovery();
    let database = TestDatabase::create_empty().await;
    let directory = TestDir::new();
    let worker = |name: &str| {
        let pid_file = directory.file(name);
        let manifest = manifest_with(&recovery, &database, Path::new(&pid_file));
        RunningWorker::start(manifest, definitions())
    };
    let first = worker("first.pid");
    // It waits until the worker has installed the schema and registered; the wait after it
    // reads a table of that schema.
    let class = registered_class(&database).await;
    until_serving(&database).await;
    let (number, _first_start) = newest_worker(&database).await.expect("the first worker");
    lose_the_registration(&database, number).await;

    let second = worker("second.pid");
    until("the second worker registers", BOOT_WAIT, || async {
        newest_worker(&database).await.is_some()
    })
    .await;
    let of_the_second = newest_worker(&database).await;
    assert_eq!(of_the_second.map(|(worker_id, _)| worker_id), Some(number));
    until("the first worker stops itself", BOOT_WAIT, || async {
        first.has_self_stopped()
    })
    .await;
    // In a process of its own the exit would follow. Here its stop runs to the end.
    first.request_stop();
    until("the first worker ended", BOOT_WAIT, || async {
        first.has_ended()
    })
    .await;

    assert!(!second.has_self_stopped() && !second.has_ended());
    assert_eq!(newest_worker(&database).await, of_the_second, "it lives on");
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run =
        send_attempts_when_open(&pool, super::tests::TASK_NAME, class, br#"{"n":1}"#, 1).await;
    let record = tokio::time::timeout(BOOT_WAIT, ended_run(&pool, run))
        .await
        .expect("the second worker runs the task");
    assert_eq!(record.outcome, RunEndKind::Completed);
    let _stopped = second.stop().await;
    pool.close();
    database.drop().await;
}

/// The begun work of a dead worker ends at the end of its settle span, and does
/// not wait for the regular recovery turn after it. The turns are 8 s apart: the
/// first one finds the dead worker, its settle span of 1 s ends after it, and the
/// next regular one comes 7 s later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_begun_work_of_a_dead_worker_does_not_wait_for_the_turn_after_its_settle_span() {
    let recovery = slow_beat_recovery();
    let turn_every = Duration::from_micros(recovery.beat_interval_micros);
    let settle_span = Duration::from_secs(1);
    let scene =
        scene_with_a_begun_attempt(&recovery, LostWorker::DeclaredDead { settle_span }).await;
    until_the_serving_worker_takes_a_snapshot(&scene).await;
    let serves_since = Instant::now();
    let bound = turn_every + settle_span + WRITE_AND_POLL_ALLOWANCE;
    let waited = tokio::time::timeout(bound, ended_run(&scene.pool, scene.run)).await;
    let record = waited.unwrap_or_else(|_| {
        panic!("the attempt of the dead worker did not end within {bound:?} of the first turns")
    });
    println!(
        "the attempt of the dead worker ended {:?} after the start of the turns",
        serves_since.elapsed()
    );
    assert_eq!(record.outcome, RunEndKind::Failed);
    let _stopped = scene.serving.stop().await;
    scene.pool.close();
    scene.database.drop().await;
}

/// A worker that keeps beating is never declared dead: its row stays live and
/// its attempt stays begun for twice the death span, whatever the wake
/// interval of the recovery turns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_keeps_beating_is_not_declared_dead_at_the_short_wake_interval() {
    let scene = scene_with_a_begun_attempt(&short_timing_recovery(), LostWorker::Beats).await;
    let death_span = Duration::from_micros(short_timing_recovery().death_span_micros());
    let _since = beat_while_the_serving_worker_observes(&scene).await;
    let started = Instant::now();
    while started.elapsed() < death_span * 2 {
        beat_once(&scene.database, scene.lost_worker_id).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let row = scene
        .database
        .client()
        .query_one(
            "SELECT (SELECT dead_at IS NULL FROM perennial.perennial_workers WHERE worker_id = $1), \
                    (SELECT count(*) FROM perennial.perennial_attempt_queue \
                     WHERE task_run_id = $2 AND state = 3)",
            &[&scene.lost_worker_id, &scene.run],
        )
        .await
        .expect("read the row and the entry");
    assert!(row.get::<_, bool>(0), "the beating worker is live");
    assert_eq!(row.get::<_, i64>(1), 1, "its attempt is still begun");
    let _stopped = scene.serving.stop().await;
    scene.pool.close();
    scene.database.drop().await;
}
