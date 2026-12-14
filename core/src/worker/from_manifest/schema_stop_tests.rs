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

use super::serve_tests::{assert_nothing_left, RunningWorker};
use super::tests::{definitions, parsed, worker_document_on};
use super::*;
use crate::test_support::TestDatabase;
use crate::worker::executor::slots::scripted::{child_answering_every_run, TestDir};

/// Records a migration row of `version` with `minimum`.
async fn record_migration(database: &TestDatabase, version: i64, minimum: i64) {
    database
        .client()
        .execute(
            "INSERT INTO horsies.horsies_migrations \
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
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions());
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;

    record_migration(&database, 2, 2).await;
    let end = worker.end_by_itself().await;

    let WorkerRunEnd::SchemaStopped { stop, .. } = end else {
        panic!("the worker ends with the schema stop: {end:?}");
    };
    assert_eq!(stop.newest_version, 2);
    assert_eq!(stop.own_version, 1);
    assert_eq!(stop.minimum_compatible, 2);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// A migration that every build serves does not stop the worker: it serves
/// until its own stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compatible_migration_while_the_worker_serves_does_not_stop_it() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions());
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;

    record_migration(&database, 2, 1).await;
    tokio::time::sleep(std::time::Duration::from_secs(8)).await;

    let stopped = worker.stop().await;
    super::serve_tests::assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}
