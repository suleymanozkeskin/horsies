//! The host code registry: the closed traits that the core calls.
//!
//! The code of one app ([`AppCode`]) is frozen after create. The same value
//! serves the child host, the test runtime, `replay_test`, `check_live` and
//! `serve`. Each trait is closed: the core calls exactly these, and a host
//! implements them once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::check::CheckText;
use crate::core::workflow::WorkflowVersionNumber;
use crate::core::TaskRegistry;
use crate::host::DurableContextHandle;
use crate::refusal::RegisteredName;
use crate::worker::executor::child_host::{ChildStartHook, SeatPreparation};
use crate::worker::from_manifest::AppCodec;
use crate::workflow_engine::durable::database_step::{DatabaseStepBodyError, DatabaseStepTx};
use crate::workflow_engine::durable::{DurableBodyError, DurableBodyResult};
use crate::workflow_engine::graph_runtime::{GraphBuilder, GraphBuilderRegistry};

/// The future of a database step body.
pub type DatabaseStepFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>>;

/// The body of a database step: the transaction of the attempt and the plain
/// input bytes. The core calls it when a database step runs.
pub trait DatabaseStepBody: Send + Sync {
    /// Runs the body in `tx` and answers the plain output bytes.
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a>;
}

impl<F> DatabaseStepBody for F
where
    F: for<'a, 'tx> Fn(DatabaseStepTx<'a, 'tx>, Vec<u8>) -> DatabaseStepFuture<'a> + Send + Sync,
{
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        self(tx, plain_input)
    }
}

/// The future of one run of a durable body.
pub type DurableBodyFuture =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send>>;

/// The body of a durable function: called once for each wake-up of its run,
/// with the context of the wake-up.
pub trait DurableBody: Send + Sync {
    /// Replays the body over the journal of the run, with `context`.
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture;
}

impl<F> DurableBody for F
where
    F: Fn(DurableContextHandle) -> DurableBodyFuture + Send + Sync,
{
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        self(context)
    }
}

/// Which stored value a type check judges.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StoredValueOwner {
    /// The outcome of a task.
    TaskOutcome(RegisteredName),
    /// The outcome of a workflow version.
    WorkflowOutcome {
        name: RegisteredName,
        version: WorkflowVersionNumber,
    },
    /// The input of a task: the stored input of a data schedule whose target
    /// is the task.
    TaskInput(RegisteredName),
    /// The input of a workflow version: the stored input of a data schedule
    /// whose target is the workflow, at its newest version of this build.
    WorkflowInput {
        name: RegisteredName,
        version: WorkflowVersionNumber,
    },
    /// The outcome of a durable function step that runs a task: the step's
    /// target task and the function version that declares it.
    DurableStepOutcome {
        function: RegisteredName,
        version: WorkflowVersionNumber,
        step: RegisteredName,
    },
}

/// Why a stored value does not fit the type of this build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeMismatch {
    /// What does not fit, in the words of the host.
    pub detail: CheckText,
}

/// The type check of a stored value. `check_live` calls it to compare the
/// stored outcomes and the stored schedule inputs with the types of this
/// build (`STORED_OUTCOME_TYPE_CHANGED`, `SCHEDULE_STORED_INPUT_DOES_NOT_FIT`).
pub trait StoredValueTypeCheck: Send + Sync {
    /// Whether the plain bytes `stored` fit the type.
    ///
    /// Errors: [`TypeMismatch`] when they do not.
    fn check(&self, stored: &[u8]) -> Result<(), TypeMismatch>;
}

/// The key of a workflow in the code registry: its name and version.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowCodeKey {
    pub name: RegisteredName,
    pub version: WorkflowVersionNumber,
}

/// Why a registration of code is refused. Nothing was registered.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CodeRegistrationRefused {
    /// The workflow version has code already.
    #[error("the workflow {name:?} version {} has code already", .version.get())]
    WorkflowCodeRegistered {
        name: String,
        version: WorkflowVersionNumber,
    },
}

/// The code of one durable function version: its body.
#[derive(Clone)]
pub struct DurableCode {
    pub body: Arc<dyn DurableBody>,
}

/// The bodies of durable functions and the builders of graphs, by workflow
/// name and version.
#[derive(Clone, Default)]
pub struct WorkflowCode {
    durable: BTreeMap<WorkflowCodeKey, DurableCode>,
    graphs: GraphBuilderRegistry,
}

impl WorkflowCode {
    /// No workflow code.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `body` as the durable function `key`. The step limit of its
    /// segments is the checked declaration of the version, which the engine
    /// gives the body host with the wake-up.
    ///
    /// Errors: [`CodeRegistrationRefused::WorkflowCodeRegistered`] when the
    /// version has code already (a durable body or a graph builder).
    pub fn register_durable(
        &mut self,
        key: WorkflowCodeKey,
        body: Arc<dyn DurableBody>,
    ) -> Result<(), CodeRegistrationRefused> {
        self.refuse_registered(&key)?;
        self.durable.insert(key, DurableCode { body });
        Ok(())
    }

    /// Registers `builder` as the graph `key`.
    ///
    /// Errors: [`CodeRegistrationRefused::WorkflowCodeRegistered`] when the
    /// version has code already (a durable body or a graph builder).
    pub fn register_graph(
        &mut self,
        key: &WorkflowCodeKey,
        builder: Arc<dyn GraphBuilder>,
    ) -> Result<(), CodeRegistrationRefused> {
        self.refuse_registered(key)?;
        self.graphs
            .register(key.name.as_str(), key.version.get(), builder);
        Ok(())
    }

    fn refuse_registered(&self, key: &WorkflowCodeKey) -> Result<(), CodeRegistrationRefused> {
        let registered = self.durable.contains_key(key)
            || self
                .graphs
                .get(key.name.as_str(), key.version.get())
                .is_some();
        match registered {
            true => Err(CodeRegistrationRefused::WorkflowCodeRegistered {
                name: key.name.as_str().to_owned(),
                version: key.version,
            }),
            false => Ok(()),
        }
    }

    /// The name and version of every registered durable body and graph
    /// builder: durable bodies first, then graphs, each in order.
    pub fn registered_versions(&self) -> Vec<(&str, i16)> {
        let durable = self
            .durable
            .keys()
            .map(|key| (key.name.as_str(), key.version.get()));
        durable.chain(self.graphs.versions()).collect()
    }

    /// The durable body of `key`, when it has one.
    pub fn durable_body(&self, key: &WorkflowCodeKey) -> Option<Arc<dyn DurableBody>> {
        self.durable.get(key).map(|code| Arc::clone(&code.body))
    }

    /// The body of the durable function `key`, when it has code.
    pub fn durable_code(&self, key: &WorkflowCodeKey) -> Option<DurableCode> {
        self.durable.get(key).cloned()
    }

    /// The graph builder of `key`, when it has one.
    pub fn graph_builder(&self, key: &WorkflowCodeKey) -> Option<Arc<dyn GraphBuilder>> {
        self.graphs.get(key.name.as_str(), key.version.get())
    }
}

/// The parts of the code of an app.
pub struct AppCodeParts {
    pub tasks: TaskRegistry,
    pub database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
    pub workflows: WorkflowCode,
    pub value_types: BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>>,
    pub child_start: ChildStartHook,
    pub codec: AppCodec,
}

/// The code of one app. Frozen after create.
///
/// The notice handlers are not part of it: `on_notice` can register them after
/// create, so they live with the client.
pub struct AppCode {
    tasks: TaskRegistry,
    database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>>,
    workflows: WorkflowCode,
    value_types: BTreeMap<StoredValueOwner, Arc<dyn StoredValueTypeCheck>>,
    child_start: ChildStartHook,
    seat_preparation: SeatPreparation,
    codec: AppCodec,
}

impl AppCode {
    /// The code made of `parts`, of a host whose seats need no start.
    pub fn new(parts: AppCodeParts) -> AppCode {
        AppCode {
            tasks: parts.tasks,
            database_steps: parts.database_steps,
            workflows: parts.workflows,
            value_types: parts.value_types,
            child_start: parts.child_start,
            seat_preparation: SeatPreparation::NothingToPrepare,
            codec: parts.codec,
        }
    }

    /// The code of an app that has `tasks` and nothing else: no database step,
    /// no workflow code, no type check, no start hook and plain values.
    pub fn of_tasks(tasks: TaskRegistry) -> AppCode {
        AppCode::new(AppCodeParts {
            tasks,
            database_steps: BTreeMap::new(),
            workflows: WorkflowCode::new(),
            value_types: BTreeMap::new(),
            child_start: ChildStartHook::NoHook,
            codec: AppCodec::PlainValues,
        })
    }

    /// This code, for a host that makes the seats of a child with `preparation`.
    pub fn with_seat_preparation(mut self, preparation: SeatPreparation) -> AppCode {
        self.seat_preparation = preparation;
        self
    }

    /// Takes the seat preparation out, for the one child host that runs it.
    /// Leaves [`SeatPreparation::NothingToPrepare`] behind.
    pub fn take_seat_preparation(&mut self) -> SeatPreparation {
        std::mem::replace(
            &mut self.seat_preparation,
            SeatPreparation::NothingToPrepare,
        )
    }

    /// The registered tasks, async and blocking.
    pub fn tasks(&self) -> &TaskRegistry {
        &self.tasks
    }

    /// The body of the database step `name`, when it has one.
    pub fn database_step(&self, name: &RegisteredName) -> Option<Arc<dyn DatabaseStepBody>> {
        self.database_steps.get(name).map(Arc::clone)
    }

    /// The name of every database step that has a body, in order.
    pub fn database_step_names(&self) -> impl Iterator<Item = &RegisteredName> {
        self.database_steps.keys()
    }

    /// The code of the workflows.
    pub fn workflows(&self) -> &WorkflowCode {
        &self.workflows
    }

    /// The type check of the stored value of `owner`, when it has one.
    pub fn value_type_check(
        &self,
        owner: &StoredValueOwner,
    ) -> Option<Arc<dyn StoredValueTypeCheck>> {
        self.value_types.get(owner).map(Arc::clone)
    }

    /// The start hooks of a child.
    pub fn child_start(&self) -> &ChildStartHook {
        &self.child_start
    }

    /// Takes the start hooks out, for the one child host that runs them (each
    /// hook is a `FnOnce`). Leaves [`ChildStartHook::NoHook`] behind.
    pub fn take_child_start(&mut self) -> ChildStartHook {
        std::mem::replace(&mut self.child_start, ChildStartHook::NoHook)
    }

    /// How the app stores its values.
    pub fn codec(&self) -> &AppCodec {
        &self.codec
    }
}
