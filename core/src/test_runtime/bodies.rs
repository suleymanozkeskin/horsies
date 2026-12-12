//! The code that a test runtime runs in place of an app's process: the
//! stand-in bodies of tasks, the bodies of durable functions, the builders
//! of graphs, and the stand-in bodies of database steps.
//!
//! A stand-in is a fake of an outside call, never of horsies: the runtime
//! claims, begins and ends every attempt through the production engine, and
//! only the body between the begin and the end is the test's own.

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

use crate::core::config::app_databases::AppDatabaseName;
use crate::workflow_engine::durable::database_step::{
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTarget, DatabaseStepTx,
};
use crate::workflow_engine::durable::DurableStepOutcome;
use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult, DurableContext};
use crate::workflow_engine::graph_runtime::{GraphBuilder, GraphBuilderRegistry};
use crate::workflow_engine::quarantine::{CodePlace, QuarantineDetail};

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
    /// The plain input bytes of the run.
    pub input: Vec<u8>,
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
pub type AsyncStandIn = Arc<dyn Fn(AttemptView) -> StandInFuture + Send + Sync>;

/// A blocking stand-in body: the runtime runs it on a thread of the
/// blocking pool.
pub type BlockingStandIn = Arc<dyn Fn(AttemptView) -> StandInResult + Send + Sync>;

/// A stand-in body of a task, by the way it runs.
#[derive(Clone)]
pub(crate) enum TaskStandIn {
    Async(AsyncStandIn),
    Blocking(BlockingStandIn),
}

/// The future of a stand-in body of a database step.
pub type DatabaseStepStandInFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>>;

/// A stand-in body of a database step: the transaction of the attempt and
/// the plain input bytes.
pub type DatabaseStepStandIn = Arc<
    dyn for<'a, 'tx> Fn(DatabaseStepTx<'a, 'tx>, Vec<u8>) -> DatabaseStepStandInFuture<'a>
        + Send
        + Sync,
>;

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

    pub(crate) fn task(&self, task_name: &str) -> Option<TaskStandIn> {
        locked(&self.tasks).get(task_name).cloned()
    }

    /// The names of the tasks that have a stand-in body.
    pub(crate) fn task_names(&self) -> Vec<String> {
        locked(&self.tasks).keys().cloned().collect()
    }

    fn database_step(&self, task_name: &str) -> Option<DatabaseStepStandIn> {
        locked(&self.database_steps).get(task_name).cloned()
    }
}

/// What a durable function body sees of its runtime: the target of its
/// database steps and their stand-in bodies.
#[derive(Clone)]
pub struct RuntimeEnvironment {
    target: DatabaseStepTarget,
    stand_ins: StandIns,
}

/// The name of the app database entry that the database steps of a test
/// runtime run on.
const DATABASE_STEP_APP_DATABASE: &str = "main";

impl RuntimeEnvironment {
    pub(crate) fn new(pool: Arc<crate::db::CorePool>, stand_ins: StandIns) -> Self {
        let app_database = match AppDatabaseName::parse(DATABASE_STEP_APP_DATABASE) {
            Ok(name) => name,
            Err(refused) => panic!("the app database name of the runtime is refused: {refused}"),
        };
        Self {
            target: DatabaseStepTarget { pool, app_database },
            stand_ins,
        }
    }

    /// Runs the database step `task_name` of the running wake-up with its
    /// stand-in body. A step with no stand-in body quarantines the run with
    /// the code raised in the durable function body.
    pub async fn database_step(
        &self,
        ctx: &mut DurableContext,
        task_name: &str,
        plain_input: Vec<u8>,
        config: DatabaseStepConfig,
    ) -> Result<DurableStepOutcome, DurableBodyError> {
        let Some(body) = self.stand_ins.database_step(task_name) else {
            return Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                CodePlace::DurableFunctionBody,
                &format!("the test runtime has no stand-in body for database step {task_name}"),
            )));
        };
        let input = plain_input.clone();
        ctx.database_step(
            &self.target,
            task_name,
            plain_input,
            config,
            &[],
            move |tx| body(tx, input.clone()),
        )
        .await
    }
}

/// The future of one run of a durable function body.
pub type DurableBodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

/// A durable function body: called once for each wake-up of its run.
pub type DurableBody = Arc<
    dyn for<'a> Fn(&'a mut DurableContext, RuntimeEnvironment) -> DurableBodyFuture<'a>
        + Send
        + Sync,
>;

/// The workflow code of a runtime: the bodies of durable functions and
/// the builders of graphs, by workflow name and version.
#[derive(Clone, Default)]
pub struct WorkflowCode {
    durable: HashMap<(String, i16), DurableBody>,
    graphs: GraphBuilderRegistry,
}

impl WorkflowCode {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `body` as the durable function `name` version `version`.
    pub fn durable(mut self, name: &str, version: i16, body: DurableBody) -> Self {
        let _replaced = self.durable.insert((name.to_owned(), version), body);
        self
    }

    /// Registers `builder` as the graph `name` version `version`.
    pub fn graph(mut self, name: &str, version: i16, builder: Arc<dyn GraphBuilder>) -> Self {
        let _registry = self.graphs.register(name, version, builder);
        self
    }

    pub(crate) fn durable_body(&self, name: &str, version: i16) -> Option<DurableBody> {
        self.durable.get(&(name.to_owned(), version)).cloned()
    }

    pub(crate) fn graphs(&self) -> &GraphBuilderRegistry {
        &self.graphs
    }
}
