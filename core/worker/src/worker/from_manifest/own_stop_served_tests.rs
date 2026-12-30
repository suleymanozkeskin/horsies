//! Tests of the own stop of a worker built from its manifest: a worker that
//! stops with nothing held writes its stop, and the operations read says
//! stopped at once.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::tests::{definitions, registered_class, until, worker_manifest_on, BOOT_WAIT};
use crate::worker::executor::slots::scripted::child_answering_every_run;
use crate::worker::own_stop::OwnStopWrite;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::worker_facts::{
    read_worker_facts, WorkerEntry, WorkerStateOfRow,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

/// A worker that is stopped with no entry held writes `stopped_at`, reads
/// `Stopped` in the operations read at once, and leaves the claims, the beat
/// and the reaper nothing to do with its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_that_stops_with_nothing_held_reads_stopped_in_the_operations_read_at_once() {
    let database = TestDatabase::create_empty().await;
    let directory = TestDir::new();
    let command = child_answering_every_run(Path::new(&directory.file("worker.pid")), 7);
    let worker = RunningWorker::start(worker_manifest_on(database.url(), &command), definitions());
    let _class = registered_class(&database).await;
    until_serving(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let before = read_worker_facts(&pool, StatementLog::Off)
        .await
        .expect("read before the stop");
    let states_before: Vec<WorkerStateOfRow> = before.workers.iter().map(state_of).collect();
    assert_eq!(states_before, [WorkerStateOfRow::Live]);

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let OwnStopWrite::Written { stopped_at } = stopped.own_stop else {
        panic!("the worker wrote its stop: {:?}", stopped.own_stop);
    };

    let after = read_worker_facts(&pool, StatementLog::Off)
        .await
        .expect("read after the stop");
    let states_after: Vec<WorkerStateOfRow> = after.workers.iter().map(state_of).collect();
    assert_eq!(states_after, [WorkerStateOfRow::Stopped { stopped_at }]);
    let dead_at_is_null: bool = database
        .client()
        .query_one(
            "SELECT dead_at IS NULL FROM perennial.perennial_workers",
            &[],
        )
        .await
        .expect("read the row")
        .get(0);
    assert!(dead_at_is_null, "the worker was not declared dead");
    pool.close();
    database.drop().await;
}

/// Waits until a worker serves: boot writes one state snapshot before the
/// children boot, and the snapshot loop writes its first snapshot after the
/// serve loops start. The second row proves the worker serves.
pub(super) async fn until_serving(database: &TestDatabase) {
    until("a worker serves", BOOT_WAIT, || async {
        database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_worker_states",
                &[],
            )
            .await
            .expect("read the snapshots")
            .get::<_, i64>(0)
            >= 2
    })
    .await;
}

fn state_of(entry: &WorkerEntry) -> WorkerStateOfRow {
    match entry {
        WorkerEntry::Reported(worker) => worker.state,
        WorkerEntry::NotYetReported(worker) => worker.state,
    }
}
