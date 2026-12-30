//! A worker that serves while a migration commits with a minimum above its
//! build: it stops at once, with no drain, and `run_worker` ends with the
//! schema stop. Runs on PostgreSQL 18.2 with a scripted child (a real
//! process).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;

use serde_json::json;

use super::serve_tests::{assert_nothing_left, RunningWorker};
use super::tests::{definitions, until, worker_document_on, BOOT_WAIT};
use super::*;
use crate::worker::executor::slots::scripted::child_answering_every_run;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::config::recovery::BEAT_INTERVAL_MIN_MICROS;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::migrations::expected_schema_version;
use perennial_core_store::test_support::TestDatabase;

/// The manifest of a worker that beats at the shortest interval: only a beat
/// reads the schema chain of a serving worker.
fn manifest_with_short_beats(database: &TestDatabase, command: &ChildCommand) -> WorkerManifest {
    let mut document = worker_document_on(database.url(), command);
    document["recovery"]["beat_interval_micros"] = json!(BEAT_INTERVAL_MIN_MICROS);
    parsed(&document)
}

/// The beat count of the one worker of `database`; `None` before it registered.
async fn beat_count(database: &TestDatabase) -> Option<i64> {
    database
        .client()
        .query_opt("SELECT beat_count FROM perennial.perennial_workers", &[])
        .await
        .ok()
        .flatten()
        .map(|row| row.get(0))
}

/// Waits until the worker registered and its child wrote its pid.
async fn wait_until_the_worker_serves(database: &TestDatabase, child_pid_file: &Path) {
    until("the worker has a child and beats", BOOT_WAIT, || async {
        let child_started =
            std::fs::read_to_string(child_pid_file).is_ok_and(|pid| pid.ends_with('\n'));
        child_started && beat_count(database).await.is_some()
    })
    .await;
}

/// Waits until one beat that began after this call is written. The next beat
/// can have read the schema chain before the call; the one after it cannot.
async fn wait_for_a_later_beat(database: &TestDatabase) {
    let seen = beat_count(database)
        .await
        .expect("the worker is registered");
    until("two more beats", BOOT_WAIT, || async {
        beat_count(database)
            .await
            .is_some_and(|count| count >= seen + 2)
    })
    .await;
}

/// Records a migration row of `version` with `minimum`.
async fn record_migration(database: &TestDatabase, version: i64, minimum: i64) {
    database
        .client()
        .execute(
            "INSERT INTO perennial.perennial_migrations \
                 (version, description, installed_on, checksum, execution_time, \
                  min_compatible_version) \
             VALUES ($1, 'applied while the worker runs', now(), '\\x00'::bytea, 0, $2)",
            &[&version, &minimum],
        )
        .await
        .expect("record a migration");
}

/// A breaking migration that commits while the worker serves stops it: the
/// end is [`WorkerRunEnd::SchemaStopped`] with the versions, the self-stop
/// hook did not run, the held child is gone, and no connection is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_breaking_migration_while_the_worker_serves_stops_it_with_the_schema_stop() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let manifest = manifest_with_short_beats(&database, &command);
    let worker = RunningWorker::start(manifest, definitions());
    wait_until_the_worker_serves(&database, Path::new(&pid_file)).await;

    let newer = expected_schema_version() + 1;
    record_migration(&database, newer, newer).await;
    let end = worker.end_by_itself().await;

    let WorkerRunEnd::SchemaStopped { stop } = end else {
        panic!("the worker ends with the schema stop: {end:?}");
    };
    assert_eq!(stop.newest_version, newer);
    assert_eq!(stop.own_version, expected_schema_version());
    assert_eq!(stop.minimum_compatible, newer);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// A migration that every build serves does not stop the worker: a beat reads
/// it, and the worker serves until its own stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compatible_migration_while_the_worker_serves_does_not_stop_it() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let manifest = manifest_with_short_beats(&database, &command);
    let worker = RunningWorker::start(manifest, definitions());
    wait_until_the_worker_serves(&database, Path::new(&pid_file)).await;

    record_migration(&database, expected_schema_version() + 1, 1).await;
    wait_for_a_later_beat(&database).await;

    let stopped = worker.stop().await;
    super::serve_tests::assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}
