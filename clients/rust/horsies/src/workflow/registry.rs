//! The graph workflow builder registry of an app: the builders that child
//! graph nodes and starts name, by builder name, and the child builds that
//! the core's workflow steps ask of it.
//!
//! A builder has an input or has none. One without input (`I = ()`) has
//! one spec, built and checked when it registers. One with input has a
//! build: decode the input text with the input type, run the user's build
//! on a new spec builder of the app that registered it. The core calls the
//! build for each child graph node of the builder (with the node's input,
//! its `args_from` members merged), and a start with input calls it.
//!
//! The registry is the child spec source of the core's workflow steps
//! ([`ChildSpecSource`]): for a child graph node, it loads the builder by
//! its name, takes the builder input that the core merges
//! ([`merged_child_input`]), runs the build, and answers the child's spec
//! data, or the node's failure with Python's error envelope. The core
//! refuses no recursive builder: the depth limit of 32 stops a nesting at
//! run time, and [`WorkflowRegistry::check_findings`] reports a nesting that
//! reaches it for certain (Python's nesting check).

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use horsies_core::{
    build_failed_error, merged_child_input, node_failure_result, params_decode_failed_error,
    params_refused_error, subworkflow_load_failed_error, ChildSpecError, ChildSpecFuture,
    ChildSpecRequest, ChildSpecSource, ChildSpecUnavailable, ClientChildSpec, ClientSpec,
    NodeInput, RefusedMember, TaskError, MAX_CHECK_CHILD_GRAPH_BUILDS, MAX_CHILD_GRAPH_DEPTH,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use super::builder::{GraphWorkflowBuilderNotFound, UserBuild};
use super::child_node::NodeParams;
use super::node::{unread_node_member, TypeTag};
use super::spec::{BuiltSpec, GraphWorkflowSpecBuilder, SpecBody, SpecNode};
use super::spec_data::client_spec;
use crate::send::TaskFunctions;
use crate::task::body::{decode_checked, raw_value_of, value_parts, DecodeFailure, ValueParts};
use crate::{AppConfig, HorsiesError, HorsiesErrorCode, ValidationReport};

/// The function that builds a child from its input, as the error texts of
/// a child build name it.
const BUILD_FUNCTION: &str = "build";

/// The input text of a child graph node that gives no input, of the build
/// of a builder without input, and of its check case.
pub(crate) const NO_INPUT_TEXT: &str = "{}";

/// The text from which `()` input decodes: an input text with no member.
const UNIT_INPUT_TEXT: &str = "null";

/// The build of a registered builder from an input text: its spec from the
/// input text (first argument) and the names of the members of that text
/// that hold `args_from` results (second argument).
pub(crate) type InputBuild =
    Arc<dyn Fn(&str, &[String]) -> Result<BuiltSpec, InputBuildRefused> + Send + Sync + 'static>;

/// Why the build of a builder from an input text gave no spec.
#[derive(Debug, Clone)]
pub(crate) enum InputBuildRefused {
    /// The input member `key` does not decode to the field of that name,
    /// or no field takes it; the build did not run. The node stores
    /// `WORKER_SERIALIZATION_ERROR`.
    Member { key: String, cause: String },
    /// The input does not decode as a whole (a field with no member, for
    /// one); the build did not run. `text` is the decode's text. The node
    /// stores `RUN_ENQUEUE_FAILED` with the text after Python's prefix
    /// `Subworkflow build failed: `.
    Undecodable { text: String },
    /// The build returned this refusal. The node stores
    /// `RUN_ENQUEUE_FAILED`.
    Failed(HorsiesError),
    /// The build panicked with this text. The node stores
    /// `RUN_ENQUEUE_FAILED`.
    Panicked(String),
}

/// What a registered builder builds.
#[derive(Clone)]
pub(crate) enum BuilderKind {
    /// No input (`I = ()`): the one spec, built at the registration.
    WithoutInput(Arc<BuiltSpec>),
    /// An input: the build from the input text.
    WithInput(InputBuild),
}

/// A registered graph workflow builder.
#[derive(Clone)]
pub(crate) struct RegisteredBuilder {
    pub(crate) name: String,
    /// The input type `I`: a typed lookup and a child node find the builder
    /// only with this type.
    pub(crate) input_type: TypeTag,
    /// The output type `T`, compared as `input_type` is.
    pub(crate) output_type: TypeTag,
    pub(crate) kind: BuilderKind,
    /// The user's build as a `UserBuild<I, T>`, for the typed lookup.
    pub(crate) typed_build: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for RegisteredBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RegisteredBuilder")
            .field("name", &self.name)
            .field("input_type", &self.input_type)
            .field("output_type", &self.output_type)
            .finish_non_exhaustive()
    }
}

impl RegisteredBuilder {
    /// The builder `name` with the user's build `build`: for `I = ()`, its
    /// one spec, built now on a spec builder whose task nodes resolve
    /// against `tasks`, the typed functions of the registering app; for
    /// another `I`, the build over the input text, on a new spec builder of
    /// `tasks` for each build.
    ///
    /// Errors, for `I = ()` only: the refusal of the build (`HRS-302` for a
    /// node of a task that the app does not register, for one), and
    /// `GRAPH_BUILDER_EXCEPTION` (HRS-029) for a build that
    /// panicked.
    pub(crate) fn of<I, T>(
        name: &str,
        tasks: &Arc<TaskFunctions>,
        build: UserBuild<I, T>,
    ) -> Result<Self, HorsiesError>
    where
        I: Serialize + DeserializeOwned + 'static,
        T: 'static,
    {
        let typed_build: Arc<dyn Any + Send + Sync> = Arc::new(Arc::clone(&build));
        let input_build = input_build(name, tasks, build);
        let kind = match TypeId::of::<I>() == TypeId::of::<()>() {
            true => BuilderKind::WithoutInput(Arc::new(
                input_build(NO_INPUT_TEXT, &[])
                    .map_err(|refused| registration_refusal(name, refused))?,
            )),
            false => BuilderKind::WithInput(input_build),
        };
        Ok(Self {
            name: name.to_owned(),
            input_type: TypeTag::of::<I>(),
            output_type: TypeTag::of::<T>(),
            kind,
            typed_build,
        })
    }

    /// The spec of this builder from the input text `text`, whose members
    /// `result_members` hold `args_from` results. A builder without input
    /// gives its one spec, after the text decodes as `()` (no member).
    ///
    /// Errors: the refusals of [`decode_input`], and of the build.
    fn spec_from(
        &self,
        text: &str,
        result_members: &[String],
    ) -> Result<BuiltSpec, InputBuildRefused> {
        match &self.kind {
            BuilderKind::WithoutInput(spec) => {
                decode_input::<()>(text, result_members)?;
                Ok((**spec).clone())
            }
            BuilderKind::WithInput(build) => build(text, result_members),
        }
    }
}

/// The build of the builder `name` from an input text: decode the text as
/// `I` ([`decode_input`]), then run `build` on a new spec builder of
/// `tasks`, with a panic caught ([`run_user_build`]).
fn input_build<I, T>(name: &str, tasks: &Arc<TaskFunctions>, build: UserBuild<I, T>) -> InputBuild
where
    I: Serialize + DeserializeOwned + 'static,
    T: 'static,
{
    let name = name.to_owned();
    let tasks = Arc::clone(tasks);
    Arc::new(
        move |text: &str, result_members: &[String]| -> Result<BuiltSpec, InputBuildRefused> {
            let input = decode_input::<I>(text, result_members)?;
            let spec_builder = GraphWorkflowSpecBuilder::new(name.clone(), Arc::clone(&tasks));
            run_user_build(|| build(spec_builder, input).map(|spec| spec.into_built()))
        },
    )
}

/// A check case of a registered builder: the builder name, the encoded
/// input that the check builds the spec from, and the members of that input
/// that hold a dependency result (read as `args_from` members are).
#[derive(Debug, Clone)]
pub(crate) struct CheckCase {
    pub(crate) builder_name: String,
    pub(crate) input_text: String,
    pub(crate) result_members: Vec<String>,
}

/// The registered builders and check cases.
struct Registered {
    /// The builders by builder name.
    builders: BTreeMap<String, RegisteredBuilder>,
    check_cases: Vec<CheckCase>,
}

/// The graph workflow builder registry of one app. Shared by the app, its
/// builders and its task runtime, so a builder registered early sees a
/// builder registered later.
pub(crate) struct WorkflowRegistry {
    config: AppConfig,
    registered: RwLock<Registered>,
}

impl std::fmt::Debug for WorkflowRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WorkflowRegistry")
            .field("builders", &self.read().builders.len())
            .finish_non_exhaustive()
    }
}

impl WorkflowRegistry {
    /// An empty registry for the app of `config`.
    pub(crate) fn new(config: AppConfig) -> Self {
        Self {
            config,
            registered: RwLock::new(Registered {
                builders: BTreeMap::new(),
                check_cases: Vec::new(),
            }),
        }
    }

    /// The config of the app.
    pub(crate) fn config(&self) -> &AppConfig {
        &self.config
    }

    /// Register `builder` with its check cases `cases`.
    ///
    /// Errors, and nothing is registered: an empty name (`HRS-001`); a name
    /// that another builder has (`HRS-303`); for a builder without input, a
    /// task node on a queue that the app does not admit (`HRS-014`).
    pub(crate) fn register(
        &self,
        builder: RegisteredBuilder,
        cases: Vec<CheckCase>,
    ) -> Result<(), HorsiesError> {
        if builder.name.trim().is_empty() {
            return Err(
                HorsiesError::new("graph workflow builder name must not be empty")
                    .with_code(HorsiesErrorCode::GraphBuilderNoName),
            );
        }
        // A spec without input converts now, so a task queue that the app
        // does not admit is refused at its registration.
        match &builder.kind {
            BuilderKind::WithoutInput(spec) => {
                let _converted = client_spec(spec, &self.config)?;
            }
            BuilderKind::WithInput(_) => {}
        }
        let mut registered = self.write();
        if registered.builders.contains_key(&builder.name) {
            return Err(duplicate(&builder.name));
        }
        registered.check_cases.extend(cases);
        let _previous = registered.builders.insert(builder.name.clone(), builder);
        Ok(())
    }

    /// The builder `name` with the input type `input_type` and the output
    /// type `output_type`.
    ///
    /// Errors: [`GraphWorkflowBuilderNotFound::NotRegistered`] when no
    /// builder has this name; [`GraphWorkflowBuilderNotFound::OtherTypes`]
    /// when the builder of this name has another input or output type. No
    /// I/O.
    pub(crate) fn typed_builder(
        &self,
        name: &str,
        input_type: TypeTag,
        output_type: TypeTag,
    ) -> Result<RegisteredBuilder, GraphWorkflowBuilderNotFound> {
        let registered = self.read();
        let Some(builder) = registered.builders.get(name) else {
            return Err(GraphWorkflowBuilderNotFound::NotRegistered {
                builder_name: name.to_owned(),
            });
        };
        match builder.input_type == input_type && builder.output_type == output_type {
            true => Ok(builder.clone()),
            false => Err(GraphWorkflowBuilderNotFound::OtherTypes {
                builder_name: name.to_owned(),
                registered: types_text(builder.input_type, builder.output_type),
                asked: types_text(input_type, output_type),
            }),
        }
    }

    /// `spec` checked against the registered builders and converted to the
    /// core's spec data.
    ///
    /// Errors: every refusal of [`Self::spec_findings`] in one error; then
    /// the refusals of the conversion.
    pub(crate) fn prepare(&self, spec: &BuiltSpec) -> Result<ClientSpec, HorsiesError> {
        let mut report = ValidationReport::new("workflow_start");
        for finding in self.spec_findings(&self.read(), spec) {
            report.add(finding);
        }
        report.into_result()?;
        client_spec(spec, &self.config)
    }

    /// Python's check of the registered builders: a builder with input and
    /// no check case is reported (`HRS-027`); the spec of each builder
    /// without input and the spec of each check case is built, checked
    /// against the registry and the app's queues, and walked into its child
    /// graphs down to the depth limit. A nesting is reported only when it
    /// fails for certain.
    pub(crate) fn check_findings(&self) -> Vec<HorsiesError> {
        self.check_findings_within(MAX_CHECK_CHILD_GRAPH_BUILDS)
    }

    /// [`Self::check_findings`] with a walk of at most `build_bound` child
    /// builds for each root. `check_findings` gives
    /// [`MAX_CHECK_CHILD_GRAPH_BUILDS`].
    fn check_findings_within(&self, build_bound: usize) -> Vec<HorsiesError> {
        let registered = self.read();
        let mut findings = cases_required_findings(&registered);
        let roots = registered
            .builders
            .values()
            .filter_map(|builder| match &builder.kind {
                BuilderKind::WithoutInput(spec) => Some((**spec).clone()),
                BuilderKind::WithInput(_) => None,
            })
            .collect::<Vec<BuiltSpec>>();
        for case in &registered.check_cases {
            let built = registered
                .builders
                .get(&case.builder_name)
                .map(|builder| builder.spec_from(&case.input_text, &case.result_members));
            match built {
                Some(Ok(spec)) => self.check_root(&registered, &spec, build_bound, &mut findings),
                Some(Err(refused)) => findings.push(case_finding(&case.builder_name, refused)),
                None => unreachable!("a check case is registered with its builder"),
            }
        }
        for spec in &roots {
            self.check_root(&registered, spec, build_bound, &mut findings);
        }
        findings
    }

    fn check_root(
        &self,
        registered: &Registered,
        spec: &BuiltSpec,
        build_bound: usize,
        findings: &mut Vec<HorsiesError>,
    ) {
        findings.extend(self.spec_findings(registered, spec));
        if let Err(refused) = client_spec(spec, &self.config) {
            findings.push(refused);
        }
        self.walk(
            registered,
            spec,
            &[],
            &mut ChildBuildBudget::new(build_bound),
            findings,
        );
    }

    /// The refusals of the child graph nodes of `spec`: a child builder that
    /// is not registered, or that is registered with other input or output
    /// types (`HRS-304`).
    fn spec_findings(&self, registered: &Registered, spec: &BuiltSpec) -> Vec<HorsiesError> {
        spec.nodes
            .iter()
            .filter_map(|node| match &node.body {
                SpecBody::Graph {
                    builder_name,
                    input_type,
                    ..
                } => match registered.builders.get(builder_name) {
                    None => Some(unregistered_child(spec, node, "is not registered")),
                    Some(builder)
                        if builder.input_type == *input_type
                            && builder.output_type == node.output =>
                    {
                        None
                    }
                    Some(builder) => Some(unregistered_child(
                        spec,
                        node,
                        &format!(
                            "is registered as {}, not {}",
                            types_text(builder.input_type, builder.output_type),
                            types_text(*input_type, node.output)
                        ),
                    )),
                },
                SpecBody::Task { .. } => None,
            })
            .collect()
    }

    /// Walk the child graph nodes of `spec`, reached by `path`, into the
    /// children that the check can build (Python `_check_subworkflow_node`).
    /// The walk is at most [`MAX_CHILD_GRAPH_DEPTH`] levels deep: the
    /// decision stops it at the limit. It builds at most
    /// [`MAX_CHECK_CHILD_GRAPH_BUILDS`] children for one root: `budget`
    /// counts them, and the first build past the bound is the finding
    /// `HRS-039`.
    fn walk(
        &self,
        registered: &Registered,
        spec: &BuiltSpec,
        path: &[NestingStep],
        budget: &mut ChildBuildBudget,
        findings: &mut Vec<HorsiesError>,
    ) {
        for node in &spec.nodes {
            let SpecBody::Graph {
                builder_name,
                params,
                ..
            } = &node.body
            else {
                continue;
            };
            // A node with args_from takes input from results at run time:
            // its child is not built.
            if !node.args_from.is_empty() {
                continue;
            }
            let Some(builder) = registered.builders.get(builder_name) else {
                continue;
            };
            let input_text = match params {
                NodeParams::NotGiven => NO_INPUT_TEXT.to_owned(),
                NodeParams::Given(input) => input.to_text(),
            };
            let step = NestingStep {
                builder_name: builder_name.clone(),
                input_text: input_text.clone(),
                start: match node.dependencies.is_empty() {
                    true => ChildStart::WithItsWorkflow,
                    false => ChildStart::AfterDependencies,
                },
            };
            match decide_nesting(path, &node.node_id, step) {
                NestingDecision::StopWithoutFinding => {}
                NestingDecision::StopWithFinding(finding) => findings.push(finding),
                NestingDecision::WalkChild(child_path) => match budget.take(&node.node_id) {
                    BuildDecision::Granted => {
                        if let Some(child) = child_for_check(node, builder, &input_text, findings) {
                            findings.extend(self.spec_findings(registered, &child));
                            if let Err(refused) = client_spec(&child, &self.config) {
                                findings.push(refused);
                            }
                            self.walk(registered, &child, &child_path, budget, findings);
                        }
                    }
                    BuildDecision::RefusedFirst(finding) => findings.push(finding),
                    BuildDecision::RefusedAgain => {}
                },
            }
        }
    }

    /// The answer of the child spec source for the child graph node of
    /// `request` (Python `build_child_workflow`), in this order:
    ///
    /// 1. The builder whose name the node stores (in the core's definition
    ///    key slot); none fails the node with `CHILD_GRAPH_LOAD_FAILED`.
    /// 2. The builder input that the core merges ([`merged_child_input`]):
    ///    its node failures fail the node.
    /// 3. A builder without input gives its spec; one with input decodes the
    ///    input with its input type ([`decode_input`]) and runs the build. A
    ///    member that does not decode, or that no input field takes, fails
    ///    the node with `WORKER_SERIALIZATION_ERROR`; an input that does not
    ///    decode as a whole with `RUN_ENQUEUE_FAILED` and the decode's text
    ///    ([`params_decode_failed_error`]); a failed or panicked build, or a
    ///    spec that the conversion refuses, with `RUN_ENQUEUE_FAILED` and
    ///    the class of the error.
    /// 4. The spec, converted to the core's spec data with the classes of
    ///    the app's queues.
    ///
    /// Errors: [`ChildSpecUnavailable::Raised`], not retryable, for a stored
    /// node input that the core's merge refuses, and for a node error that
    /// does not encode. Runs the user's build; no I/O.
    pub(crate) fn child_spec_answer(
        &self,
        request: &ChildSpecRequest,
    ) -> Result<ClientChildSpec, ChildSpecUnavailable> {
        let builder = request
            .definition_key
            .as_deref()
            .and_then(|name| self.read().builders.get(name).cloned());
        let Some(builder) = builder else {
            return node_fails(
                request,
                subworkflow_load_failed_error(
                    &request.parent_workflow_name,
                    request.task_index,
                    request.definition_key.as_deref(),
                ),
            );
        };
        let input = match merged_child_input(request) {
            Ok(NodeInput::Input(input)) => input,
            Ok(NodeInput::NodeFails(error)) => return node_fails(request, error),
            Err(refused) => return Err(build_raised(request, refused.to_string())),
        };
        let failure = match builder.spec_from(input.text(), input.args_from_keys()) {
            Ok(spec) => match client_spec(&spec, &self.config) {
                Ok(client) => return Ok(ClientChildSpec::Built(client)),
                Err(refused) => built_failed(request, &refused),
            },
            Err(InputBuildRefused::Member { key, cause }) => params_refused_error(
                request.parent_workflow_id,
                request.task_index,
                RefusedMember {
                    key: &key,
                    cause: &cause,
                },
                &input,
                BUILD_FUNCTION,
            ),
            Err(InputBuildRefused::Undecodable { text }) => params_decode_failed_error(
                request.parent_workflow_id,
                &request.parent_workflow_name,
                request.task_index,
                &text,
            ),
            Err(InputBuildRefused::Failed(error)) => built_failed(request, &error),
            Err(InputBuildRefused::Panicked(text)) => built_failed(
                request,
                &HorsiesError::new(format!("the build panicked: {text}")),
            ),
        };
        node_fails(request, failure)
    }

    fn read(&self) -> RwLockReadGuard<'_, Registered> {
        // A registration holds the lock only to insert prepared values, and
        // a read only to copy them; neither panics with it held.
        self.registered
            .read()
            .expect("the workflow registry lock is never held across a panic")
    }

    fn write(&self) -> RwLockWriteGuard<'_, Registered> {
        self.registered
            .write()
            .expect("the workflow registry lock is never held across a panic")
    }
}

/// The input and output type names, for messages. Pure.
fn types_text(input_type: TypeTag, output_type: TypeTag) -> String {
    format!(
        "GraphWorkflowBuilder<{}, {}>",
        input_type.name(),
        output_type.name()
    )
}

/// The refusal of the registration of the builder `name` without input,
/// whose one build refused with `refused`. Pure.
fn registration_refusal(name: &str, refused: InputBuildRefused) -> HorsiesError {
    match refused {
        InputBuildRefused::Failed(error) => error,
        InputBuildRefused::Panicked(text) => HorsiesError::new(format!(
            "graph workflow builder '{name}' panicked when it was registered"
        ))
        .with_code(HorsiesErrorCode::GraphBuilderException)
        .with_note(text)
        .with_help("graph workflow builders must return a spec or a HorsiesError"),
        InputBuildRefused::Member { key, cause } => HorsiesError::new(format!(
            "graph workflow builder '{name}' refused its empty input"
        ))
        .with_code(HorsiesErrorCode::GraphInputNotSerializable)
        .with_note(format!("input member '{key}': {cause}")),
        InputBuildRefused::Undecodable { text } => HorsiesError::new(format!(
            "graph workflow builder '{name}' refused its empty input"
        ))
        .with_code(HorsiesErrorCode::GraphInputNotSerializable)
        .with_note(text),
    }
}

/// The finding of a check case of the builder `builder_name` whose build
/// refused with `refused`: `GRAPH_CHECK_CASE_INVALID` (HRS-028), or
/// `GRAPH_BUILDER_EXCEPTION` (HRS-029) for a panic. Pure.
fn case_finding(builder_name: &str, refused: InputBuildRefused) -> HorsiesError {
    let invalid = |note: String| {
        HorsiesError::new(format!(
            "graph workflow builder '{builder_name}' refused a check case"
        ))
        .with_code(HorsiesErrorCode::GraphCheckCaseInvalid)
        .with_note(note)
    };
    match refused {
        InputBuildRefused::Member { key, cause } => {
            invalid(format!("input member '{key}': {cause}"))
        }
        InputBuildRefused::Undecodable { text } => invalid(text),
        InputBuildRefused::Failed(error) => invalid(error.to_string()),
        InputBuildRefused::Panicked(text) => HorsiesError::new(format!(
            "graph workflow builder '{builder_name}' panicked on a check case"
        ))
        .with_code(HorsiesErrorCode::GraphBuilderException)
        .with_note(text)
        .with_help("graph workflow builders must return a spec or a HorsiesError"),
    }
}

/// The finding of each builder with input that has no check case: the
/// check has no input to build it with (`GRAPH_CHECK_CASES_REQUIRED`,
/// HRS-027; Python `_check_one_builder`). A builder without input needs no
/// case: the check builds its one spec. Pure.
fn cases_required_findings(registered: &Registered) -> Vec<HorsiesError> {
    let with_cases = registered
        .check_cases
        .iter()
        .map(|case| case.builder_name.as_str())
        .collect::<BTreeSet<&str>>();
    registered
        .builders
        .values()
        .filter_map(|builder| match &builder.kind {
            BuilderKind::WithoutInput(_) => None,
            BuilderKind::WithInput(_) => match with_cases.contains(builder.name.as_str()) {
                true => None,
                false => Some(cases_required(builder)),
            },
        })
        .collect()
}

/// The finding of the builder with input `builder`, which has no check
/// case (HRS-027). Pure.
fn cases_required(builder: &RegisteredBuilder) -> HorsiesError {
    HorsiesError::new(format!(
        "graph workflow builder '{}' has no check case",
        builder.name
    ))
    .with_code(HorsiesErrorCode::GraphCheckCasesRequired)
    .with_note(format!("input type: {}", builder.input_type.name()))
    .with_help(
        "register the builder with a check case: registration().add_check_case(input), or \
         GraphWorkflowBuilderRegistration::new(name, build).add_check_case(input)",
    )
}

/// The registry answers the core's child builds. The answer is ready when
/// the future is made: the build runs on the step's task.
impl ChildSpecSource for WorkflowRegistry {
    fn child_spec(&self, request: ChildSpecRequest) -> ChildSpecFuture<'_> {
        let answer = self.child_spec_answer(&request);
        Box::pin(async move { answer })
    }
}

/// The answer that fails the node of `request` with `error`, stored in its
/// result envelope.
///
/// Errors: [`ChildSpecUnavailable::Raised`] when the envelope does not
/// encode. Pure.
fn node_fails(
    request: &ChildSpecRequest,
    error: TaskError,
) -> Result<ClientChildSpec, ChildSpecUnavailable> {
    let message = error.to_string();
    match node_failure_result(error) {
        Ok(failure_result) => Ok(ClientChildSpec::NodeFails {
            message,
            failure_result,
        }),
        Err(refused) => Err(build_raised(request, refused.to_string())),
    }
}

/// `RUN_ENQUEUE_FAILED` of the node of `request` for a build that
/// failed with `error`. Pure.
fn built_failed(request: &ChildSpecRequest, error: &HorsiesError) -> TaskError {
    build_failed_error(
        request.parent_workflow_id,
        &request.parent_workflow_name,
        request.task_index,
        &ChildSpecError::of_builder(error),
    )
}

/// The refusal of the build of the child of `request` for `cause`. Pure.
fn build_raised(request: &ChildSpecRequest, cause: String) -> ChildSpecUnavailable {
    ChildSpecUnavailable::Raised {
        subject: format!(
            "build of the child of {}:{}",
            request.parent_workflow_name, request.task_index
        ),
        cause,
    }
}

/// Run `build`, user code that builds a spec, with a panic caught at this
/// boundary: a panic is [`InputBuildRefused::Panicked`] with the panic
/// text, as Python records a raised exception of a builder. The core then
/// stores `RUN_ENQUEUE_FAILED` on the node, and the step goes on; the check
/// reports `HRS-029`.
fn run_user_build(
    build: impl FnOnce() -> Result<BuiltSpec, HorsiesError>,
) -> Result<BuiltSpec, InputBuildRefused> {
    match std::panic::catch_unwind(AssertUnwindSafe(build)) {
        Ok(built) => built.map_err(InputBuildRefused::Failed),
        Err(panic) => Err(InputBuildRefused::Panicked(panic_text(panic.as_ref()))),
    }
}

/// The text of a panic payload: the message of `panic!` with a literal or
/// a format string; other payloads name no text.
fn panic_text(payload: &(dyn std::any::Any + Send)) -> String {
    match (
        payload.downcast_ref::<&'static str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => (*text).to_owned(),
        (None, Some(text)) => text.clone(),
        (None, None) => "a panic payload that is not text".to_owned(),
    }
}

/// The input of a builder, decoded from the input text `text` with the
/// input type `P`, with the rule of the static check of a node's input
/// ([`decode_check`](super::node::decode_check)):
///
/// - `()` reads `null` and `{}`, as a task with no parameters does, and
///   takes no member ([`decode_unit_input`]).
/// - Another type decodes `text`. Then each member that is not an
///   `args_from` member (named in `result_members`) must bind to a field of
///   `P` at every depth: the encoding of the decoded input holds it
///   ([`unread_node_member`]). This is Python's refusal of a key that no
///   input of the builder takes, also for an input type that does not deny
///   unknown fields. The `args_from` members hold results: they are
///   decoded and not compared.
///
/// Errors: [`InputBuildRefused::Member`] for a member whose value does not
/// decode or that binds to no field, named by the first key of its path;
/// [`InputBuildRefused::Undecodable`] for a failure of the params as a
/// whole (a field with no member, for one). Pure.
fn decode_input<P: Serialize + DeserializeOwned + 'static>(
    text: &str,
    result_members: &[String],
) -> Result<P, InputBuildRefused> {
    let refused = |failure: DecodeFailure| params_refusal::<P>(&failure);
    match TypeId::of::<P>() == TypeId::of::<()>() {
        true => decode_unit_input::<P>(text),
        false => {
            let params = decode_checked::<P>(text.as_bytes()).map_err(refused)?;
            let compared = static_members(text, result_members).map_err(refused)?;
            let compared: Vec<&str> = compared.iter().map(String::as_str).collect();
            unread_node_member(text.as_bytes(), &params, &compared).map_err(refused)?;
            Ok(params)
        }
    }
}

/// The params `()` from the params text `text`. An object with no member
/// reads as `null`; the first member of an object binds to no field, with
/// the text that the static check gives for a task with no parameters. A
/// value that is not an object goes to the decode as it is: `null` decodes,
/// and the decode refuses the others. The members are read as texts, with
/// no number parse ([`value_parts`]); the callers pass a text that passed
/// the strict read rule.
///
/// Errors: [`InputBuildRefused::Member`] for a member;
/// [`InputBuildRefused::Undecodable`] for a text that does not decode as
/// `()`. Pure.
fn decode_unit_input<P: DeserializeOwned>(text: &str) -> Result<P, InputBuildRefused> {
    let refused = |failure: DecodeFailure| params_refusal::<P>(&failure);
    let params = raw_value_of(text.as_bytes()).map_err(refused)?;
    let unit_text = match value_parts(params) {
        ValueParts::Object(members) => match members.into_iter().next() {
            Some((key, _value)) => {
                return Err(InputBuildRefused::Member {
                    cause: format!("{key}: unknown field `{key}`, there are no fields"),
                    key,
                });
            }
            None => UNIT_INPUT_TEXT,
        },
        ValueParts::List(_) | ValueParts::Null | ValueParts::Scalar => text,
    };
    decode_checked::<P>(unit_text.as_bytes()).map_err(refused)
}

/// The members of the params text `text` that are not named in
/// `result_members`: the static members of the node input. A text that is
/// not an object has none. The keys are read with no number parse
/// ([`value_parts`]); the callers pass a text that passed the strict read
/// rule. Pure.
///
/// Errors: the decode failure of a text that does not read as JSON.
fn static_members(text: &str, result_members: &[String]) -> Result<Vec<String>, DecodeFailure> {
    Ok(match value_parts(raw_value_of(text.as_bytes())?) {
        ValueParts::Object(members) => members
            .into_iter()
            .map(|(key, _value)| key)
            .filter(|key| !result_members.contains(key))
            .collect(),
        ValueParts::List(_) | ValueParts::Null | ValueParts::Scalar => Vec::new(),
    })
}

/// The refusal of the params type `P` for `failure`: at a member, named by
/// the first key of its path ([`InputBuildRefused::Member`]); at the params
/// as a whole ([`InputBuildRefused::Undecodable`]). Pure.
fn params_refusal<P>(failure: &DecodeFailure) -> InputBuildRefused {
    let key = failure
        .path
        .split(['.', '['])
        .next()
        .filter(|key| !key.is_empty())
        .map(str::to_owned);
    match key {
        Some(key) => InputBuildRefused::Member {
            key,
            cause: failure.to_string(),
        },
        None => InputBuildRefused::Undecodable {
            text: format!(
                "the params do not decode as {}: {failure}",
                std::any::type_name::<P>()
            ),
        },
    }
}

/// The child spec of a child graph node for the check, or `None` when the
/// check cannot build it; a refusal of the build is a finding (Python
/// `_build_child_spec_for_check`). The walk builds no child of a node with
/// `args_from` members: every member of the input text is a static member.
fn child_for_check(
    node: &SpecNode,
    builder: &RegisteredBuilder,
    input_text: &str,
    findings: &mut Vec<HorsiesError>,
) -> Option<BuiltSpec> {
    match builder.spec_from(input_text, &[]) {
        Ok(spec) => Some(spec),
        Err(InputBuildRefused::Member { key, cause }) => {
            findings.push(
                HorsiesError::new("the input of a child graph node does not fit its builder")
                    .with_code(HorsiesErrorCode::GraphInputNotSerializable)
                    .with_note(format!("node '{}': input '{key}': {cause}", node.node_id))
                    .with_help("fix the input, or the input type of the builder"),
            );
            None
        }
        Err(InputBuildRefused::Undecodable { text }) => {
            findings.push(
                HorsiesError::new(text).with_code(HorsiesErrorCode::GraphInputNotSerializable),
            );
            None
        }
        Err(InputBuildRefused::Failed(error)) => {
            findings.push(error);
            None
        }
        Err(InputBuildRefused::Panicked(text)) => {
            findings.push(
                HorsiesError::new(format!(
                    "graph workflow builder '{}' panicked on the input of node '{}'",
                    builder.name, node.node_id
                ))
                .with_code(HorsiesErrorCode::GraphBuilderException)
                .with_note(text)
                .with_help("graph workflow builders must return a spec or a HorsiesError"),
            );
            None
        }
    }
}

/// The refusal of a second builder named `name`. Pure.
fn duplicate(name: &str) -> HorsiesError {
    HorsiesError::new(format!(
        "graph workflow builder '{name}' is registered twice"
    ))
    .with_code(HorsiesErrorCode::GraphBuilderDuplicateName)
    .with_help("give each graph workflow builder its own name")
}

/// The refusal of the child graph node `node` of `spec`, whose builder
/// `cause` names: not registered, or registered with other types. Pure.
fn unregistered_child(spec: &BuiltSpec, node: &SpecNode, cause: &str) -> HorsiesError {
    HorsiesError::new(format!(
        "graph '{}' node '{}' references child graph workflow builder '{}', which {cause}",
        spec.name, node.node_id, node.name
    ))
    .with_code(HorsiesErrorCode::GraphBuilderNotRegistered)
    .with_help(
        "register the child builder on the app with the node's input and output types: \
         #[horsies::graph_workflow_builder] or register_graph_workflow_builder",
    )
}

// ---------------------------------------------------------------------------
// The nesting decision (Python `nesting_check.py`)
// ---------------------------------------------------------------------------

/// When the engine starts the child graph run of a child graph node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildStart {
    /// The node waits for no node: its child starts with its workflow.
    WithItsWorkflow,
    /// The node waits for other nodes; their results decide whether the
    /// child starts.
    AfterDependencies,
}

/// One child graph node on the path from a root spec.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NestingStep {
    builder_name: String,
    /// The stored input text of the node.
    input_text: String,
    start: ChildStart,
}

/// What the check does with the child of one node.
#[derive(Debug)]
enum NestingDecision {
    /// Build the child and walk it with this path.
    WalkChild(Vec<NestingStep>),
    /// Do not build the child: results at run time decide whether the
    /// nesting reaches the depth limit.
    StopWithoutFinding,
    /// Do not build the child: the nesting reaches the depth limit for
    /// certain.
    StopWithFinding(HorsiesError),
}

/// The decision for the child of node `node_id`, whose step is `step`,
/// reached by `path` (Python `decide_nesting`), in this order:
///
/// - The same definition with the same params is on `path`: stop; report
///   `HRS-037` when no node from the earlier one to this one waits for
///   other nodes.
/// - The child would be deeper than the limit: stop; report `HRS-036` when
///   no node on the path waits for other nodes.
/// - Otherwise walk the child.
///
/// Pure.
fn decide_nesting(path: &[NestingStep], node_id: &str, step: NestingStep) -> NestingDecision {
    let mut walked = path.to_vec();
    walked.push(step);
    let step = &walked[walked.len() - 1];
    let earlier = path.iter().position(|earlier| {
        earlier.builder_name == step.builder_name && earlier.input_text == step.input_text
    });
    if let Some(index) = earlier {
        return match starts_for_certain(&walked[index + 1..]) {
            true => NestingDecision::StopWithFinding(
                HorsiesError::new("a graph includes itself with the same input")
                    .with_code(HorsiesErrorCode::GraphChildGraphSelfNesting)
                    .with_note(format!(
                        "node '{node_id}': builder '{}' with this input is already on the \
                         path from the root, and no node between the two waits for other nodes",
                        step.builder_name
                    ))
                    .with_help("change the input at each level, so that the nesting ends"),
            ),
            false => NestingDecision::StopWithoutFinding,
        };
    }
    if path.len() >= MAX_CHILD_GRAPH_DEPTH as usize {
        return match starts_for_certain(&walked) {
            true => NestingDecision::StopWithFinding(
                HorsiesError::new("child graph nesting passes the depth limit")
                    .with_code(HorsiesErrorCode::GraphChildGraphDepthLimit)
                    .with_note(format!(
                        "node '{node_id}': its child workflow would have depth {}; the limit is \
                         {MAX_CHILD_GRAPH_DEPTH}, and no node on the path waits for other nodes",
                        walked.len()
                    ))
                    .with_help(
                        "nest fewer levels; at run time this node fails with \
                         CHILD_GRAPH_DEPTH_LIMIT_REACHED",
                    ),
            ),
            false => NestingDecision::StopWithoutFinding,
        };
    }
    NestingDecision::WalkChild(walked)
}

/// Whether the walk of one root may build one more child.
#[derive(Debug)]
enum BuildDecision {
    Granted,
    /// The bound is reached and this is the first refusal: the walk reports
    /// the finding.
    RefusedFirst(HorsiesError),
    /// The bound is reached and the walk reported it already.
    RefusedAgain,
}

/// The builds of child specs in the nesting walk of one root spec, at most
/// `bound` (Python `ChildBuildBudget`). The check gives
/// [`MAX_CHECK_CHILD_GRAPH_BUILDS`].
#[derive(Debug)]
struct ChildBuildBudget {
    bound: usize,
    builds: usize,
    reported: bool,
}

impl ChildBuildBudget {
    fn new(bound: usize) -> Self {
        Self {
            bound,
            builds: 0,
            reported: false,
        }
    }

    /// Count one build of the child of node `node_id` and say whether it
    /// may go on. Changes only the counts of this budget.
    fn take(&mut self, node_id: &str) -> BuildDecision {
        match (self.builds < self.bound, self.reported) {
            (true, _) => {
                self.builds += 1;
                BuildDecision::Granted
            }
            (false, true) => BuildDecision::RefusedAgain,
            (false, false) => {
                self.reported = true;
                BuildDecision::RefusedFirst(
                    HorsiesError::new("the child graph nesting walk reached its bound of builds")
                        .with_code(HorsiesErrorCode::GraphCheckBuildLimit)
                        .with_note(format!(
                            "node '{node_id}': the walk of this workflow built \
                             {} child workflows and stopped; the \
                             rest of its nesting is not checked",
                            self.bound
                        ))
                        .with_help("nest fewer child workflows in this workflow"),
                )
            }
        }
    }
}

/// Whether the engine starts the child of each step with no wait.
fn starts_for_certain(steps: &[NestingStep]) -> bool {
    steps
        .iter()
        .all(|step| step.start == ChildStart::WithItsWorkflow)
}

#[cfg(test)]
mod tests;
