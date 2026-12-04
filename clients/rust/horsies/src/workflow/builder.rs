//! The registered graph workflow builder, its registration, and the app's
//! registration and lookup methods.
//!
//! - [`GraphWorkflowBuilder<I, T>`]: a registered builder with the input
//!   type `I` (`()` for no input) and the output type `T`. It builds the
//!   spec from an input, starts it, makes the child graph nodes of the
//!   builder, and makes the handles of its runs.
//! - [`GraphWorkflowBuilderRegistration<I, T>`]: a builder with its check
//!   cases, before it registers.
//!
//! The builder name identifies the graph: the registry, the child graph
//! nodes and the stored runs name the builder by it. Every lookup names
//! the app that it goes through, so two apps of one process register
//! apart.

use std::any::TypeId;
use std::sync::Arc;

use horsies_core::core::codec::to_json_bytes_strict;
use horsies_core::core::workflow::validate_start_retry;
use horsies_core::{RunStartError, StartRefusalCause};
use serde::de::DeserializeOwned;
use serde::Serialize;
use uuid::Uuid;

use super::child_node::GraphWorkflowNode;
use super::handle::GraphWorkflowHandle;
use super::input::case_input;
use super::node::TypeTag;
use super::registry::{CheckCase, RegisteredBuilder, NO_INPUT_TEXT};
use super::spec::{GraphWorkflowSpec, GraphWorkflowSpecBuilder};
use super::start::{new_workflow_id, WorkflowStarter};
use crate::send::TaskFunctions;
use crate::{Horsies, HorsiesError, HorsiesErrorCode, TaskRuntime};

/// The user's build of a graph workflow builder: the spec from a new spec
/// builder and the input.
pub(crate) type UserBuild<I, T> = Arc<
    dyn Fn(GraphWorkflowSpecBuilder, I) -> Result<GraphWorkflowSpec<T>, HorsiesError> + Send + Sync,
>;

/// Why a typed lookup of a graph workflow builder found none.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphWorkflowBuilderNotFound {
    /// The app registers no graph workflow builder of this name.
    #[error(
        "graph workflow builder '{builder_name}' is not registered on this app; register it in \
         main"
    )]
    NotRegistered { builder_name: String },
    /// The builder of this name has another input or output type.
    #[error("graph workflow builder '{builder_name}' is registered as {registered}, not {asked}")]
    OtherTypes {
        builder_name: String,
        registered: String,
        asked: String,
    },
}

/// A registered graph workflow builder with the input `I` and the output
/// `T` (Python `GraphWorkflowBuilder[T]`). Clones share one app.
pub struct GraphWorkflowBuilder<I, T> {
    name: String,
    build: UserBuild<I, T>,
    tasks: Arc<TaskFunctions>,
    starter: WorkflowStarter,
}

impl<I, T> Clone for GraphWorkflowBuilder<I, T> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            build: Arc::clone(&self.build),
            tasks: Arc::clone(&self.tasks),
            starter: self.starter.clone(),
        }
    }
}

impl<I, T> std::fmt::Debug for GraphWorkflowBuilder<I, T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GraphWorkflowBuilder")
            .field("name", &self.name)
            .field("input", &std::any::type_name::<I>())
            .field("output", &std::any::type_name::<T>())
            .finish_non_exhaustive()
    }
}

impl<I, T> GraphWorkflowBuilder<I, T> {
    /// The builder name.
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl<I, T> GraphWorkflowBuilder<I, T>
where
    I: Serialize + DeserializeOwned + 'static,
    T: DeserializeOwned + 'static,
{
    /// The builder `name` of the app whose typed functions are `tasks` and
    /// whose starter is `starter`, with the input `I` and the output `T`.
    ///
    /// Errors: the refusals of the registry's typed lookup. No I/O.
    fn found(
        name: &str,
        tasks: &Arc<TaskFunctions>,
        starter: &WorkflowStarter,
    ) -> Result<Self, GraphWorkflowBuilderNotFound> {
        let registered =
            starter
                .registry()
                .typed_builder(name, TypeTag::of::<I>(), TypeTag::of::<T>())?;
        let build = registered
            .typed_build
            .downcast_ref::<UserBuild<I, T>>()
            .map(Arc::clone)
            .expect("the registry stores the build with the input and output types it compared");
        Ok(Self {
            name: registered.name,
            build,
            tasks: Arc::clone(tasks),
            starter: starter.clone(),
        })
    }

    /// The spec of this builder with `input`: the build runs on a new spec
    /// builder of the app. No start, no I/O.
    ///
    /// Errors: the refusals of the build.
    pub fn build(&self, input: I) -> Result<GraphWorkflowSpec<T>, HorsiesError> {
        (self.build)(
            GraphWorkflowSpecBuilder::new(self.name.clone(), Arc::clone(&self.tasks)),
            input,
        )
    }

    /// A child graph node of this builder, for
    /// `GraphWorkflowSpecBuilder::graph_workflow`.
    pub fn node(&self) -> GraphWorkflowNode<I, T> {
        GraphWorkflowNode::of_builder(&self.name)
    }

    /// Build the spec with `input` and start it with a new run id.
    ///
    /// Errors: `VALIDATION_FAILED` for a build that refused; else the start
    /// errors of `RunStartErrorCode`.
    pub async fn start(&self, input: I) -> Result<GraphWorkflowHandle<T>, RunStartError> {
        self.start_with_id(input, new_workflow_id()).await
    }

    /// Build the spec with `input` and start it with the run id `run_id`. A
    /// run that already has this id and this start command is not started
    /// again: its handle is returned.
    ///
    /// Errors: `VALIDATION_FAILED` for a build that refused, with `run_id`;
    /// `WORKFLOW_ID_CONFLICT` for an id of another builder;
    /// `WORKFLOW_COMMAND_CONFLICT` for an id of a run of this builder with
    /// another start command, or of a child graph run; else the start
    /// errors.
    pub async fn start_with_id(
        &self,
        input: I,
        run_id: Uuid,
    ) -> Result<GraphWorkflowHandle<T>, RunStartError> {
        let spec = self.start_build(input, run_id)?;
        self.starter.start(spec.built(), run_id).await
    }

    /// Build the spec with `input` and start it again after the failed
    /// start `error`, with the run id of `error`.
    ///
    /// Errors, in this order: `VALIDATION_FAILED` for an error that is not
    /// `ENQUEUE_FAILED`, `ASYNC_CONTEXT` or `RELEASE_LINE_NOT_YET_ADVANCED`,
    /// or of another builder (the build does not run), and for a build that
    /// refused; else the start errors. The retry builds the spec again, so
    /// a spec that changed since the failed start meets the stored command
    /// as another command.
    pub async fn resend_start(
        &self,
        input: I,
        error: &RunStartError,
    ) -> Result<GraphWorkflowHandle<T>, RunStartError> {
        let run_id = validate_start_retry(error, &self.name)?;
        let spec = self.start_build(input, run_id)?;
        self.starter.start(spec.built(), run_id).await
    }

    /// The spec of a start with `input` as the run `run_id`.
    ///
    /// Errors: `VALIDATION_FAILED` with the cause `Check` for a build that
    /// refused; nothing is written.
    fn start_build(&self, input: I, run_id: Uuid) -> Result<GraphWorkflowSpec<T>, RunStartError> {
        self.build(input)
            .map_err(|error| RunStartError::ValidationFailed {
                message: error.to_string(),
                workflow_name: self.name.clone(),
                workflow_id: run_id,
                cause: StartRefusalCause::Check,
            })
    }

    /// The handle of the run `run_id` of this builder, started earlier. No
    /// I/O; a read of a run that does not exist answers `RunNotFound`.
    pub fn handle(&self, run_id: Uuid) -> GraphWorkflowHandle<T> {
        self.starter.handle_of(run_id)
    }
}

/// A graph workflow builder with its check cases, before it registers
/// (Python `@app.graph_workflow_builder` with `add_check_case`). The
/// attribute `#[horsies::graph_workflow_builder]` makes one with its
/// generated `registration()`. A builder with input needs at least one
/// check case: `app.check()` reports one without (`HRS-027`).
pub struct GraphWorkflowBuilderRegistration<I, T> {
    name: String,
    build: UserBuild<I, T>,
    cases: Vec<I>,
}

impl<I, T> std::fmt::Debug for GraphWorkflowBuilderRegistration<I, T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GraphWorkflowBuilderRegistration")
            .field("name", &self.name)
            .field("cases", &self.cases.len())
            .finish_non_exhaustive()
    }
}

impl<I, T> GraphWorkflowBuilderRegistration<I, T>
where
    I: Serialize + DeserializeOwned + 'static,
    T: DeserializeOwned + 'static,
{
    /// The builder `name` whose build is `build`, with no check case. No
    /// check here: [`Self::register`] checks.
    pub fn new<F>(name: impl Into<String>, build: F) -> Self
    where
        F: Fn(GraphWorkflowSpecBuilder, I) -> Result<GraphWorkflowSpec<T>, HorsiesError>
            + Send
            + Sync
            + 'static,
    {
        Self {
            name: name.into(),
            build: Arc::new(build),
            cases: Vec::new(),
        }
    }

    /// Add the check case `input`: the app's check builds the spec with it
    /// and checks the spec, and the walk into its child graphs.
    pub fn add_check_case(mut self, input: I) -> Self {
        self.cases.push(input);
        self
    }

    /// Register the builder and its check cases on `app`, and return the
    /// builder. A builder without input (`I = ()`) builds its one spec now,
    /// so the tasks of its nodes register first.
    ///
    /// Errors, and nothing is registered: `GRAPH_CHECK_CASE_INVALID`
    /// (HRS-028) for a check case that does not encode as a JSON object;
    /// the refusals of the registry (an empty name, a name that another
    /// builder has); for a builder without input, the refusals of its build
    /// (`HRS-302` for a node of a task that the app does not register) and
    /// of the conversion (a task queue that the app does not admit).
    pub fn register(self, app: &mut Horsies) -> Result<GraphWorkflowBuilder<I, T>, HorsiesError> {
        let cases = self
            .cases
            .iter()
            .map(|input| encode_case(&self.name, input))
            .collect::<Result<Vec<CheckCase>, HorsiesError>>()?;
        let registered =
            RegisteredBuilder::of(&self.name, app.functions(), Arc::clone(&self.build))?;
        app.workflows().register(registered, cases)?;
        Ok(GraphWorkflowBuilder {
            name: self.name,
            build: self.build,
            tasks: Arc::clone(app.functions()),
            starter: WorkflowStarter::of(app),
        })
    }
}

/// The check case `input` of the builder `builder_name`, encoded as the
/// input text of a child graph node: `{}` for `()`. A member that holds a
/// dependency result (a `TaskOutcome` field) is kept as its result envelope
/// and named in the case's result members, so the build reads it as it
/// reads an `args_from` member (Python passes the outcome to the builder).
///
/// Errors: `GRAPH_CHECK_CASE_INVALID` (HRS-028) for an input that does
/// not encode as a JSON object, or a member, other than a result, that
/// breaks a rule of a user value. Pure.
fn encode_case<I>(builder_name: &str, input: &I) -> Result<CheckCase, HorsiesError>
where
    I: Serialize + DeserializeOwned + 'static,
{
    // The input `()` of a builder without input is the text of a node that
    // gives no input.
    if TypeId::of::<I>() == TypeId::of::<()>() {
        return Ok(CheckCase {
            builder_name: builder_name.to_owned(),
            input_text: NO_INPUT_TEXT.to_owned(),
            result_members: Vec::new(),
        });
    }
    let refused = |note: String| {
        HorsiesError::new(format!(
            "graph workflow builder '{builder_name}' has a check case that does not encode"
        ))
        .with_code(HorsiesErrorCode::GraphCheckCaseInvalid)
        .with_note(note)
    };
    let bytes = to_json_bytes_strict(input)
        .map_err(|error| refused(format!("input {}: {error}", std::any::type_name::<I>())))?;
    let text = String::from_utf8(bytes)
        .map_err(|_| refused("the encoded input is not UTF-8".to_owned()))?;
    let case = case_input(&text).map_err(|refusal| refused(refusal.to_string()))?;
    Ok(CheckCase {
        builder_name: builder_name.to_owned(),
        input_text: case.text,
        result_members: case.result_members,
    })
}

impl Horsies {
    /// Register the graph workflow builder `name` whose build is `build`,
    /// with no check case, and return the builder (Python
    /// `@app.graph_workflow_builder("name")`). The closure form of the
    /// attribute `#[horsies::graph_workflow_builder]`, for builders whose
    /// names are computed. For a builder with input, `app.check()` reports
    /// `HRS-027`: register it with [`GraphWorkflowBuilderRegistration`] and
    /// a check case.
    ///
    /// Errors: the refusals of [`GraphWorkflowBuilderRegistration::register`].
    pub fn register_graph_workflow_builder<I, T, F>(
        &mut self,
        name: impl Into<String>,
        build: F,
    ) -> Result<GraphWorkflowBuilder<I, T>, HorsiesError>
    where
        I: Serialize + DeserializeOwned + 'static,
        T: DeserializeOwned + 'static,
        F: Fn(GraphWorkflowSpecBuilder, I) -> Result<GraphWorkflowSpec<T>, HorsiesError>
            + Send
            + Sync
            + 'static,
    {
        GraphWorkflowBuilderRegistration::new(name, build).register(self)
    }

    /// The registered graph workflow builder `name` of this app, with the
    /// input `I` and the output `T`.
    ///
    /// Errors: [`GraphWorkflowBuilderNotFound::NotRegistered`] for a name
    /// that this app does not register;
    /// [`GraphWorkflowBuilderNotFound::OtherTypes`] for a builder of this
    /// name with another input or output type. No I/O.
    pub fn graph_workflow_builder<I, T>(
        &self,
        name: &str,
    ) -> Result<GraphWorkflowBuilder<I, T>, GraphWorkflowBuilderNotFound>
    where
        I: Serialize + DeserializeOwned + 'static,
        T: DeserializeOwned + 'static,
    {
        GraphWorkflowBuilder::found(name, self.functions(), &WorkflowStarter::of(self))
    }
}

impl TaskRuntime {
    /// The registered graph workflow builder `name` of this runtime's app,
    /// with the input `I` and the output `T`, as
    /// [`Horsies::graph_workflow_builder`]. A start through it from a task
    /// body goes through the worker child's producer handle.
    ///
    /// Errors: as [`Horsies::graph_workflow_builder`]. No I/O.
    pub fn graph_workflow_builder<I, T>(
        &self,
        name: &str,
    ) -> Result<GraphWorkflowBuilder<I, T>, GraphWorkflowBuilderNotFound>
    where
        I: Serialize + DeserializeOwned + 'static,
        T: DeserializeOwned + 'static,
    {
        GraphWorkflowBuilder::found(name, self.functions(), self.workflow_starter())
    }
}

/// A start of the builder `name` that the app does not find with the
/// asked types, refused before any I/O, with the run id `run_id`. The
/// generated `start` of a builder attribute answers it. Pure.
pub(crate) fn start_not_found(
    not_found: &GraphWorkflowBuilderNotFound,
    name: &str,
    run_id: Uuid,
) -> RunStartError {
    RunStartError::ValidationFailed {
        message: not_found.to_string(),
        workflow_name: name.to_owned(),
        workflow_id: run_id,
        cause: StartRefusalCause::Check,
    }
}

/// The handle of the run `run_id` with the output `T` on `app`. The
/// generated `handle` of a builder attribute calls it. No I/O.
pub(crate) fn handle_on<T>(app: &Horsies, run_id: Uuid) -> GraphWorkflowHandle<T> {
    WorkflowStarter::of(app).handle_of(run_id)
}

#[cfg(test)]
mod tests;
