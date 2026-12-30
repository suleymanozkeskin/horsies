//! A worker built from its manifest whose children cannot serve on while it
//! serves: it stops as for any stop, and `run_worker` ends with the failure
//! of the children. Runs on PostgreSQL with a scripted child (a real process).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;

use super::own_stop_served_tests::until_serving;
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::tests::{
    definitions, other_connections, recorded_pid, registered_class, until, worker_manifest_on,
};
use super::*;
use crate::worker::executor::slots::board::PoolFailure;
use crate::worker::executor::slots::scripted::idle_child_until_its_boots_fail;
use crate::worker::executor::supervisor::boot::CHILD_BOOT_ATTEMPTS;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::test_support::TestDatabase;

/// A worker of one isolated child whose child dies while it serves, and
/// whose replacement children end before they are ready, does not live on
/// with no child: once the boot attempts are used, it stops gracefully (the
/// pools drain, the end path settles, it writes its own stop and keeps no
/// connection), and its end names the failure of the pools.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_whose_children_cannot_start_again_stops_gracefully_and_names_the_failure() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let (pid_file, boot_failure) = (dir.file("child.pid"), dir.file("boot.failure"));
    let command = idle_child_until_its_boots_fail(Path::new(&pid_file), Path::new(&boot_failure));
    let worker = RunningWorker::start(worker_manifest_on(database.url(), &command), definitions());
    let _class = registered_class(&database).await;
    until_serving(&database).await;
    let child = recorded_pid(Path::new(&pid_file));

    std::fs::write(&boot_failure, "3").expect("make every boot fail");
    // SAFETY: SIGKILL to the child of this worker, which the worker has not
    // reaped: it serves.
    unsafe { libc::kill(child, libc::SIGKILL) };
    let end = worker.end_by_itself().await;

    let WorkerRunEnd::ChildrenFailed { failure, stopped } = end else {
        panic!("the worker ends with the failure of its children: {end:?}");
    };
    let ChildrenServeFailed::Pool(PoolFailure::BootAttemptsExhausted { attempts, .. }) = failure
    else {
        panic!("the boot attempts of the slot were used: {failure:?}");
    };
    assert_eq!(attempts, CHILD_BOOT_ATTEMPTS);
    assert_stopped_clean(&stopped);
    assert!(
        matches!(stopped.own_stop, OwnStopWrite::Written { .. }),
        "the worker writes its own stop: {:?}",
        stopped.own_stop
    );
    until(
        "the worker's connections are gone",
        super::tests::CONNECTIONS_GONE_WAIT,
        || async { other_connections(&database).await == 0 },
    )
    .await;
    database.drop().await;
}
