//! The live worker of the parity test of the test runtime: a worker built from
//! a manifest on PostgreSQL 18.2, whose children are real processes of the core
//! test child.
//!
//! Two settings of its manifest make the same choice as a test runtime. A wake-up
//! does not linger: a linger saves a wake-up and changes no end. An isolated child
//! takes one run, so each isolated run has a fresh child.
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

use serde_json::json;
use uuid::Uuid;

use super::loss_tests::send_attempts_when_open;
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::core_test_child_command;
use super::tests::registered_class;
use super::wake_up_seat_tests::{manifest_document_of, Children};
use super::wake_up_tests::{assert_nothing_left, start_when_open, workflow_class};
use perennial_core_db::db::CorePool;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::test_support::TestDatabase;

/// The children of the worker: a graph runs two isolated tasks at once.
const CHILDREN: Children = Children {
    isolated: 2,
    shared_async: 1,
    shared_thread: 1,
};

/// A live worker that serves the default queue.
pub(crate) struct LiveWorker {
    worker: RunningWorker,
    pid_directory: TestDir,
}

impl LiveWorker {
    /// Starts a worker on `database` with `definitions`, whose bodies the core
    /// test child has, and the wake-up crash limit `wake_up_crash_limit`.
    pub(crate) fn start(
        database: &TestDatabase,
        definitions: AppDefinitions,
        wake_up_crash_limit: u32,
    ) -> Self {
        let pid_directory = TestDir::new();
        let command = core_test_child_command(pid_directory.path());
        let mut document = manifest_document_of(database.url(), &command, &CHILDREN, &[]);
        document["recovery"]["wake_up_linger_micros"] = json!(0);
        document["recovery"]["wake_up_crash_limit"] =
            json!({"kind": "LIMIT", "limit": wake_up_crash_limit});
        document["profiles"]["one_isolated"]["isolated"]["recycle"]["after"] =
            json!({"kind": "TASKS", "tasks": 1});
        Self {
            worker: RunningWorker::start(parsed(&document), definitions),
            pid_directory,
        }
    }

    /// Stops the worker, and checks that it left no child process and no
    /// connection to `database`.
    pub(crate) async fn stop(self, database: &TestDatabase) {
        let stopped = self.worker.stop().await;
        assert_stopped_clean(&stopped);
        let _children_that_ran = assert_nothing_left(self.pid_directory.path(), database).await;
    }
}

/// The ids of the retention classes of the definitions.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ClassIds {
    pub(crate) task: i16,
    pub(crate) workflow: i16,
}

/// The class ids of `database`, once a worker registered its definitions there.
pub(crate) async fn registered_classes(database: &TestDatabase) -> ClassIds {
    ClassIds {
        task: registered_class(database).await,
        workflow: workflow_class(database).await,
    }
}

/// Sends the task `name` with `input` for at most `attempts` attempts, once the
/// id ranges of `classes` are open.
pub(crate) async fn send_task(
    pool: &CorePool,
    classes: ClassIds,
    name: &str,
    input: &[u8],
    attempts: i16,
) -> Uuid {
    send_attempts_when_open(pool, name, classes.task, input, attempts).await
}

/// Starts version 1 of the workflow `name` with `input`, once the id ranges of
/// `classes` are open.
pub(crate) async fn start_run(
    pool: &CorePool,
    classes: ClassIds,
    name: &str,
    input: &[u8],
) -> Uuid {
    start_when_open(pool, name, classes.workflow, input).await
}
