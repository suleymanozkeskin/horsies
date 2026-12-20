//! The stand-in bodies of a test runtime.
//!
//! A task of the app runs its own body (from the [`AppCode`] of the app)
//! unless a test replaced it with [`StandIns`]. A stand-in is a fake of an
//! outside call, never of horsies: the runtime claims, begins and ends every
//! attempt through the production engine, and only the body between the begin
//! and the end is the test's own.
//!
//! A stand-in of a queued task gets the [`AttemptHandle`] of its attempt, so
//! it can write output and publish values as the real body does. A stand-in
//! of a database step is the host trait [`DatabaseStepBody`]: the runtime
//! wraps each database step of the app ([`OverridableDatabaseStep`]) and asks
//! the table of stand-ins first.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use uuid::Uuid;

use crate::client::AttemptHandle;
use crate::core::task::lineage::{AttemptOrigin, RerunEpoch, RootOrigin};
use crate::host::{DatabaseStepBody, DatabaseStepFuture};
use crate::workflow_engine::durable::database_step::{DatabaseStepBodyError, DatabaseStepTx};

/// What a stand-in body sees of its attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptView {
    pub task_run_id: Uuid,
    pub task_name: String,
    /// The number of this attempt, from 1.
    pub attempt: i16,
    pub max_attempts: i16,
    /// The workflow run that the task is a step of, if any.
    pub workflow_run_id: Option<Uuid>,
    /// The retention class of the claimed run. An attempt call names it: a
    /// call that names another class finds no run, and a progress write that
    /// finds none is recorded, not refused.
    pub retention_class_id: i16,
    /// The plain input bytes of the run.
    pub input: Vec<u8>,
    /// The rerun epoch of the run: none for a run that is not a rerun.
    pub rerun_epoch: RerunEpoch,
    /// What made the run: for a rerun, the run it reruns.
    pub origin: AttemptOrigin,
    /// What made the first run of the chain of the run.
    pub root_origin: RootOrigin,
    /// The id of the first task run of the chain of the run: its own id for
    /// a run that is not a rerun.
    pub operation_key: Uuid,
}

/// The declared failure of a stand-in body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandInFailure {
    pub error_code: String,
    pub error_message: Option<String>,
    pub error_data: Option<Vec<u8>>,
}

/// What a stand-in body answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StandInResult {
    /// The plain output bytes of the run.
    Completed(Vec<u8>),
    Failed(StandInFailure),
}

/// The future of an async stand-in body.
pub type StandInFuture = Pin<Box<dyn Future<Output = StandInResult> + Send>>;

/// An async stand-in body.
pub type AsyncStandIn = Arc<dyn Fn(AttemptHandle, AttemptView) -> StandInFuture + Send + Sync>;

/// A blocking stand-in body: the runtime runs it on a thread of the
/// blocking pool.
pub type BlockingStandIn = Arc<dyn Fn(AttemptHandle, AttemptView) -> StandInResult + Send + Sync>;

/// A stand-in body of a database step: the host trait of the registered body.
pub type DatabaseStepStandIn = Arc<dyn DatabaseStepBody>;

/// A stand-in body of a task, by the way it runs.
#[derive(Clone)]
pub(crate) enum TaskStandIn {
    Async(AsyncStandIn),
    Blocking(BlockingStandIn),
}

/// The stand-in bodies of a runtime, by task name. A later registration
/// of a name replaces the earlier one.
#[derive(Clone, Default)]
pub struct StandIns {
    tasks: Arc<Mutex<HashMap<String, TaskStandIn>>>,
    database_steps: Arc<Mutex<HashMap<String, DatabaseStepStandIn>>>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock means a panic while it was held; the map is still a
    // valid value.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl StandIns {
    /// No stand-in.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs `body` in place of the body of the async task `task_name`.
    pub fn set_async(&self, task_name: &str, body: AsyncStandIn) {
        let _replaced = locked(&self.tasks).insert(task_name.to_owned(), TaskStandIn::Async(body));
    }

    /// Runs `body` in place of the body of the blocking task `task_name`.
    pub fn set_blocking(&self, task_name: &str, body: BlockingStandIn) {
        let _replaced =
            locked(&self.tasks).insert(task_name.to_owned(), TaskStandIn::Blocking(body));
    }

    /// Runs `body` in place of the body of the database step `task_name`.
    pub fn set_database_step(&self, task_name: &str, body: DatabaseStepStandIn) {
        let _replaced = locked(&self.database_steps).insert(task_name.to_owned(), body);
    }

    /// The stand-in of the queued task `task_name`, when a test set one.
    pub(crate) fn task(&self, task_name: &str) -> Option<TaskStandIn> {
        locked(&self.tasks).get(task_name).cloned()
    }

    fn database_step(&self, task_name: &str) -> Option<DatabaseStepStandIn> {
        locked(&self.database_steps).get(task_name).cloned()
    }
}

/// The body of a database step in a test runtime: the stand-in of the test
/// when it set one, else the registered body of the app.
pub(crate) struct OverridableDatabaseStep {
    task_name: String,
    registered: Option<Arc<dyn DatabaseStepBody>>,
    stand_ins: StandIns,
}

impl OverridableDatabaseStep {
    /// The body of `task_name` over its registered body (when the app
    /// registers one).
    pub(crate) fn new(
        task_name: &str,
        registered: Option<Arc<dyn DatabaseStepBody>>,
        stand_ins: StandIns,
    ) -> Self {
        Self {
            task_name: task_name.to_owned(),
            registered,
            stand_ins,
        }
    }
}

impl DatabaseStepBody for OverridableDatabaseStep {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        if let Some(stand_in) = self.stand_ins.database_step(&self.task_name) {
            return stand_in.run(tx, plain_input);
        }
        match &self.registered {
            Some(registered) => registered.run(tx, plain_input),
            None => {
                let message = format!(
                    "the app registers no body for the database step `{}`",
                    self.task_name
                );
                Box::pin(async move { Err(DatabaseStepBodyError::Unhandled(message)) })
            }
        }
    }
}
