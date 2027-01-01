//! One test for each static rule of the core: a definition that makes the
//! problem and the clean definition that does not. Config rules run on the
//! worker manifest that the check builds of the worker settings.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;

use super::*;
use crate::client::SchedulerSettings;
use crate::client::{
    ChildLaunchSettings, DatabaseStepConnectionsSetting, IsolatedProcessesSettings,
    PreloadSettings, RecycleSettings, SharedProcessSettings, SharedProcessesSettings,
    TelemetrySettings, WorkerChoice, WorkerSettings, WorkflowPolicySettings,
};
use crate::client::{
    ClientConfigData, LogFormat, MetricsEndpoint, OtlpEndpoint, OtlpEndpointText, SendsAndStarts,
};
use perennial_core_durable::durable::DurableBodyResult;
use perennial_core_durable::host::{
    AppCode, AppCodeParts, DurableBody, DurableBodyFuture, WorkflowCode, WorkflowCodeKey,
};
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::app_databases::{
    AppDatabaseManifest, OutboxSchema, RelayWakeManifest,
};
use perennial_core_model::core::declarations::{
    test_durable_body, ClusterCapDeclaration, ClusterSettingsDeclaration, CodeScheduleDeclaration,
    EndHookDeadline, HookTargetSpec, PlaceReuseStart, QueueDeclaration, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope,
    RunLimitWhenFull, ScheduleTargetSpec, SignalDeclaration, TaskDeclaration, TaskKind,
    TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
    RESERVED_END_REQUEST_SIGNAL,
};
use perennial_core_model::core::declarations::{AppCodec, AppDefinitions};
use perennial_core_model::core::defaults::GRAPH_NODE_COUNT_MAXIMUM;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::fn_trait::{
    AsyncTaskFn, BlockingTaskFn, RawTaskResult, RegisteredTask, TaskMetadata,
};
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::core::{PostgresConfig, TaskRegistry};
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
use perennial_core_store::workflow_engine::graph_blueprint_data::{
    GraphBlueprintDataRefused, GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuilder, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphNodeSpec, GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
    GraphValidationProblem,
};

struct Echo;

impl AsyncTaskFn for Echo {
    fn execute(
        &self,
        _args: Vec<u8>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async {
            RawTaskResult::Ok(perennial_core_model::core::task::ResultBlocks::from_vec(
                Vec::new(),
            ))
        })
    }
}

struct Blocking;

impl BlockingTaskFn for Blocking {
    fn execute(&self, _args: Vec<u8>) -> RawTaskResult {
        RawTaskResult::Ok(perennial_core_model::core::task::ResultBlocks::from_vec(
            Vec::new(),
        ))
    }
}

fn task(name: &str, mode: ExecutionMode) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: "default".to_owned(),
            execution_mode: mode,
            run_limit: None,
            retention: None,
        },
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: Vec::new(),
    }
}

fn version(name: &str, steps: Vec<WaitTarget>, signals: &[&str]) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: name.to_owned(),
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::SharedAsync,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::AfterDue(Duration::from_secs(3_600)),
        body: WorkflowVersionBody::Graph,
        run_hooks: Vec::new(),
        step_definitions: steps,
        signals: signals.iter().map(|signal| (*signal).to_owned()).collect(),
        retention: None,
    }
}

/// The worker of the clean fixture: two isolated child processes and one
/// shared async child process of 20 seats, a workflow policy, and child
/// processes that start as the host program. It serves the queues of the
/// definitions.
fn clean_worker() -> WorkerSettings {
    let launch = ChildLaunchSettings {
        command: perennial_core_model::core::child_command::ChildCommand {
            program: "/usr/bin/true".into(),
            args: Vec::new(),
        },
        program: perennial_core_model::worker_manifest::ChildProgram::Host,
        preload: PreloadSettings::NoPreload,
        log_level: perennial_core_model::worker_manifest::WorkerLogLevel::Info,
    };
    WorkerSettings {
        isolated: IsolatedProcessesSettings::Processes {
            count: 2,
            recycle: RecycleSettings::NO_RECYCLE,
        },
        shared_async: SharedProcessesSettings::Processes(SharedProcessSettings::of_spec(
            1,
            20,
            Duration::from_secs(15),
        )),
        workflows: WorkflowPolicySettings::with_defaults(5),
        ..WorkerSettings::with_defaults("batch".to_owned(), launch)
    }
}

pub(crate) fn clean_definitions() -> AppDefinitions {
    let mut durable = version("wf.d", vec![WaitTarget::Task("t.a".to_owned())], &[]);
    durable.body = test_durable_body();
    AppDefinitions {
        queues: vec![queue_of("high", 1, Some(3)), queue_of("low", 100, None)],
        retention_classes: vec![
            RetentionClassDeclaration {
                family: RetentionFamily::Task,
                kind: RetentionKind::Period { days: 7 },
            },
            RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind: RetentionKind::Period { days: 7 },
            },
        ],
        error_codes: vec!["MY_ERROR".to_owned()],
        run_limits: Vec::new(),
        tasks: vec![
            task("t.a", ExecutionMode::SharedAsync),
            task("t.b", ExecutionMode::Isolated),
        ],
        workflows: vec![
            WorkflowDeclaration {
                name: "wf.g".to_owned(),
                form: WorkflowForm::Graph,
                signals: vec![SignalDeclaration {
                    name: "go".to_owned(),
                    buffer_limit: 2,
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                }],
                published_value_names: vec!["out".to_owned()],
            },
            WorkflowDeclaration {
                name: "wf.d".to_owned(),
                form: WorkflowForm::DurableFunction,
                signals: Vec::new(),
                published_value_names: Vec::new(),
            },
        ],
        workflow_versions: vec![
            version("wf.g", vec![WaitTarget::Task("t.a".to_owned())], &["go"]),
            durable,
        ],
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 7,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

fn one_task_blueprint() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "a",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

fn key(name: &str) -> WorkflowCodeKey {
    WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).expect("a short name"),
        version: WorkflowVersionNumber::new(1).expect("a version"),
    }
}

/// The code that implements every definition of `defs`.
pub(crate) fn code_of(defs: &AppDefinitions) -> AppCode {
    let mut tasks = TaskRegistry::new();
    for declared in &defs.tasks {
        let body = match declared.execution_mode() {
            Some(ExecutionMode::SharedThread) => RegisteredTask::Blocking {
                task: Arc::new(Blocking),
                metadata: TaskMetadata::default(),
            },
            _ => RegisteredTask::Async {
                task: Arc::new(Echo),
                metadata: TaskMetadata::default(),
            },
        };
        let _ = tasks.register(declared.name.clone(), body);
    }
    let mut workflows = WorkflowCode::new();
    // A client registers the body of a version in the form of the version.
    for declared in &defs.workflow_versions {
        let _ = match declared.body.form() {
            WorkflowForm::DurableFunction => workflows.register_durable(
                key(&declared.workflow_name),
                Arc::new(|_context| -> DurableBodyFuture {
                    Box::pin(async {
                        Ok(DurableBodyResult::Failed {
                            error_code: "E".to_owned(),
                            error_message: None,
                            error_data: None,
                        })
                    })
                }) as Arc<dyn DurableBody>,
            ),
            WorkflowForm::Graph => workflows.register_graph(
                &key(&declared.workflow_name),
                Arc::new(|_ctx: &GraphBuildContext| Ok(one_task_blueprint()))
                    as Arc<dyn GraphBuilder>,
            ),
        };
    }
    AppCode::new(AppCodeParts {
        tasks,
        database_steps: BTreeMap::new(),
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

/// The options of one task of a fixture, as its client declares them: they
/// replace the options of the task of that name in the declared form of the
/// fixture's definitions.
struct TaskFacts {
    task_name: String,
    timeout: Duration,
    declared_error_codes: Vec<String>,
    retry: DeclaredTaskRetry,
}

impl TaskFacts {
    /// Writes the facts into the task of their name in `declared`. Panics
    /// when no task has the name: the test has a bug.
    fn apply_to(self, declared: &mut DeclaredDefinitions) {
        let Some(task) = declared
            .tasks
            .iter_mut()
            .find(|task| task.name == self.task_name)
        else {
            panic!("the fixture lists the task `{}`", self.task_name);
        };
        task.timeout_micros = DeclaredNumber::Whole(
            i64::try_from(self.timeout.as_micros()).expect("a test timeout fits an i64"),
        );
        task.declared_error_codes = self
            .declared_error_codes
            .into_iter()
            .map(|code| DeclaredErrorCode {
                code,
                site: DefinitionSite::NotCaptured,
            })
            .collect();
        task.retry = self.retry;
    }
}

/// A change of the declared form of the fixture's definitions: a number that
/// the narrow form cannot hold.
type DeclaredEdit = Box<dyn FnOnce(&mut DeclaredDefinitions)>;

/// Whether the config of a fixture has a worker.
enum WorkerPresence {
    Present,
    Absent,
}

struct Fixture {
    defs: AppDefinitions,
    blueprints: Vec<BuiltBlueprint>,
    task_facts: Vec<TaskFacts>,
    declared_edits: Vec<DeclaredEdit>,
    body_scans: Vec<DurableBodyScan>,
    family: ClientFamily,
    code: Option<AppCode>,
    worker: WorkerSettings,
    worker_presence: WorkerPresence,
    database_url: String,
    session_url: Option<String>,
    app_databases: BTreeMap<String, AppDatabaseManifest>,
    scheduler: SchedulerSettings,
    otlp_trace: OtlpEndpoint,
    config_sites: crate::client::ConfigSites,
    host_problems: Vec<crate::check::ClientCheckProblem>,
}

impl Fixture {
    fn clean() -> Self {
        Self {
            defs: clean_definitions(),
            blueprints: vec![BuiltBlueprint {
                workflow_name: "wf.g".to_owned(),
                version: 1.into(),
                check_input: Vec::new(),
                answer: BuilderAnswer::Graph(one_task_blueprint()),
                node_sites: BTreeMap::new(),
            }],
            task_facts: Vec::new(),
            declared_edits: Vec::new(),
            body_scans: Vec::new(),
            family: ClientFamily::Python,
            code: None,
            worker: clean_worker(),
            worker_presence: WorkerPresence::Present,
            database_url: "postgresql://u@h/d".to_owned(),
            session_url: None,
            app_databases: BTreeMap::new(),
            scheduler: SchedulerSettings::NoScheduler,
            otlp_trace: OtlpEndpoint::Off,
            config_sites: crate::client::ConfigSites::not_captured(),
            host_problems: Vec::new(),
        }
    }

    fn problems(self) -> Vec<CheckProblemCode> {
        match self.checked() {
            Ok(_) => Vec::new(),
            Err(invalid) => invalid
                .problems
                .problems()
                .iter()
                .map(|problem| problem.code)
                .collect(),
        }
    }

    /// The answer of `check_client` for the fixture, whose config has a
    /// worker unless `worker_presence` says it has none.
    fn checked(self) -> Result<crate::check::CheckedClient, crate::check::InvalidConfig> {
        let code = self.code.unwrap_or_else(|| code_of(&self.defs));
        let worker = match self.worker_presence {
            WorkerPresence::Present => WorkerChoice::Worker(Box::new(self.worker)),
            WorkerPresence::Absent => WorkerChoice::NoWorker,
        };
        let config = ClientConfigData {
            database: crate::client::DatabaseSettings {
                session: match self.session_url {
                    Some(session) => crate::client::SessionConnection::PoolerSessionUrl(
                        perennial_core_model::manifest::core_database_url(&session),
                    ),
                    None => crate::client::SessionConnection::SameAsDatabaseUrl,
                },
                ..crate::client::DatabaseSettings::with_defaults(
                    perennial_core_model::manifest::core_database_url(&self.database_url),
                )
            },
            app_databases: self.app_databases,
            worker,
            scheduler: self.scheduler,
            telemetry: TelemetrySettings {
                logs: LogFormat::Text,
                metrics: MetricsEndpoint::NoMetricsEndpoint,
                otlp_trace: self.otlp_trace,
            },
            codec: AppCodec::PlainValues,
            sends_and_starts: SendsAndStarts::Allowed,
            process_exit: perennial_core_model::process_exit::ProcessExit::default(),
            give_up_after: crate::client::GiveUpAfter::default(),
            sites: self.config_sites.clone(),
        };
        let mut declared = DeclaredDefinitions::widened_for_test(&self.defs);
        for facts in self.task_facts {
            facts.apply_to(&mut declared);
        }
        for edit in self.declared_edits {
            edit(&mut declared);
        }
        let inputs = ClientInputs {
            family: self.family,
            config,
            definitions: declared,
            code,
            host_problems: self.host_problems,
            blueprints: self.blueprints,
            body_scans: self.body_scans,
            record_unions: Vec::new(),
        };
        check_client(inputs)
    }
}

/// The database settings of a client are those of its app connect, also
/// when the client has a worker: the worker connects with the database of
/// its own manifest. So the check parses them for the producer pool, the
/// pool profile of the app connect, which asserts it.
#[test]
fn a_client_with_a_worker_parses_its_database_settings_for_the_app_connect() {
    let checked = Fixture::clean()
        .checked()
        .unwrap_or_else(|invalid| panic!("the clean fixture passes: {:?}", invalid.problems));
    assert!(matches!(
        checked.config().worker(),
        perennial_core_operations::client_calls::config::CheckedWorker::Worker(_)
    ));
    assert_eq!(
        checked.config().connect().profile(),
        perennial_core_store::broker::PoolProfile::Producer
    );
}

/// A test of one rule: the clean fixture has no problem of `$code`, and the
/// fixture that `$mutate` changes has it.
macro_rules! rule_case {
    ($name:ident, $code:ident, |$f:ident| $mutate:block) => {
        #[test]
        fn $name() {
            let clean = Fixture::clean().problems();
            assert!(
                !clean.contains(&CheckProblemCode::$code),
                "the clean fixture has {:?}",
                clean
            );
            let mut $f = Fixture::clean();
            $mutate
            let found = $f.problems();
            assert!(
                found.contains(&CheckProblemCode::$code),
                "expected {} in {:?}",
                stringify!($code),
                found
            );
        }
    };
}

#[test]
fn the_clean_fixture_has_no_problem() {
    assert_eq!(Fixture::clean().problems(), Vec::new());
}

fn bp(nodes: Vec<GraphNodeSpec>, end: GraphEndRule) -> GraphBlueprint {
    GraphBlueprint { nodes, end }
}

fn node(seq: i32, id: &str, deps: Vec<GraphEdge>) -> GraphNodeSpec {
    GraphNodeSpec::task(seq, id, GraphTaskNodeSpec::new("t.a"), deps)
}

fn set_blueprint(f: &mut Fixture, blueprint: GraphBlueprint) {
    f.blueprints[0].answer = BuilderAnswer::Graph(blueprint);
}

fn both_end() -> GraphEndRule {
    GraphEndRule::all_of(
        Some(1),
        vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
    )
}

rule_case!(
    a_repeated_node_id_is_node_id_repeated,
    NodeIdRepeated,
    |f| {
        set_blueprint(
            &mut f,
            bp(vec![node(1, "a", vec![]), node(2, "a", vec![])], both_end()),
        );
    }
);

rule_case!(an_empty_node_id_is_node_id_invalid, NodeIdInvalid, |f| {
    set_blueprint(
        &mut f,
        bp(
            vec![node(1, "", vec![])],
            GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        ),
    );
});

rule_case!(
    an_outcome_of_a_node_that_is_no_dependency_is_node_input_not_a_dependency,
    NodeInputNotADependency,
    |f| {
        let mut second = GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.a"), vec![]);
        if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
            &mut second.kind
        {
            spec.input_bindings = vec![NodeInputBinding::NodeOutcome {
                field: "x".to_owned(),
                source_step_seq: 1,
            }];
        }
        set_blueprint(&mut f, bp(vec![node(1, "a", vec![]), second], both_end()));
    }
);

rule_case!(
    a_quorum_above_the_members_is_quorum_above_dependency_count,
    QuorumAboveDependencyCount,
    |f| {
        set_blueprint(
            &mut f,
            bp(
                vec![node(1, "a", vec![])],
                GraphEndRule::quorum_of(Some(1), 3, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_graph_of_too_many_nodes_is_graph_too_many_nodes,
    GraphTooManyNodes,
    |f| {
        let nodes = (0..GRAPH_NODE_COUNT_MAXIMUM + 1)
            .map(|index| {
                node(
                    i32::try_from(index + 1).expect("a small index"),
                    &format!("n{index}"),
                    vec![],
                )
            })
            .collect();
        set_blueprint(
            &mut f,
            bp(
                nodes,
                GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_sink_that_the_end_does_not_name_is_sink_node_not_in_end_join,
    SinkNodeNotInEndJoin,
    |f| {
        set_blueprint(
            &mut f,
            bp(
                vec![node(1, "a", vec![]), node(2, "b", vec![])],
                GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    an_output_that_the_end_does_not_require_is_output_node_not_required_by_end_join,
    OutputNodeNotRequiredByEndJoin,
    |f| {
        set_blueprint(
            &mut f,
            bp(
                vec![node(1, "a", vec![]), node(2, "b", vec![])],
                GraphEndRule::any_of(
                    Some(1),
                    vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
                ),
            ),
        );
    }
);

rule_case!(
    a_wait_for_the_end_request_is_graph_signal_wait_of_end_request,
    GraphSignalWaitOfEndRequest,
    |f| {
        let wait = GraphNodeSpec::signal_wait(
            1,
            "w",
            GraphSignalWaitNodeSpec {
                signal_name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                until: GraphTimerTarget::after_duration(Duration::from_secs(5)),
                publish_as: None,
            },
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![wait],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_signal_wait_with_no_key_for_a_signal_that_requires_one_is_signal_match_key_missing,
    SignalMatchKeyMissing,
    |f| {
        let wait = GraphNodeSpec::signal_wait(
            1,
            "w",
            GraphSignalWaitNodeSpec {
                signal_name: "go".to_owned(),
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::Required,
                match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                until: GraphTimerTarget::after_duration(Duration::from_secs(5)),
                publish_as: None,
            },
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![wait],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_signal_wait_with_a_key_for_a_signal_that_takes_none_is_signal_match_key_not_taken,
    SignalMatchKeyNotTaken,
    |f| {
        let wait = GraphNodeSpec::signal_wait(
            1,
            "w",
            GraphSignalWaitNodeSpec {
                signal_name: "go".to_owned(),
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::Given {
                    digest: uuid::Uuid::from_u128(7),
                },
                until: GraphTimerTarget::after_duration(Duration::from_secs(5)),
                publish_as: None,
            },
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![wait],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_signal_wait_with_a_match_key_above_255_bytes_is_signal_match_key_size_out_of_range,
    SignalMatchKeySizeOutOfRange,
    |f| {
        let wait = GraphNodeSpec::signal_wait(
            1,
            "w",
            GraphSignalWaitNodeSpec {
                signal_name: "go".to_owned(),
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::Required,
                match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::of_text(
                    &"k".repeat(256),
                ),
                until: GraphTimerTarget::after_duration(Duration::from_secs(5)),
                publish_as: None,
            },
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![wait],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_run_limit_key_bound_from_a_node_is_run_limit_key_is_node_reference,
    RunLimitKeyIsNodeReference,
    |f| {
        let mut second = GraphNodeSpec::task(
            2,
            "b",
            GraphTaskNodeSpec::new("t.a"),
            vec![GraphEdge::succeeded(1)],
        );
        if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
            &mut second.kind
        {
            spec.run_limit_key_field = Some("x".to_owned());
            spec.input_bindings = vec![NodeInputBinding::NodeValue {
                field: "x".to_owned(),
                source_step_seq: 1,
            }];
        }
        set_blueprint(
            &mut f,
            bp(
                vec![node(1, "a", vec![]), second],
                GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
            ),
        );
    }
);

rule_case!(
    a_zero_sleep_is_duration_not_above_zero,
    DurationNotAboveZero,
    |f| {
        let sleep = GraphNodeSpec::sleep(
            1,
            "s",
            GraphTimerTarget::after_duration(Duration::ZERO),
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![sleep],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_node_task_outside_the_among_list_of_its_call_is_node_definition_not_in_candidates,
    NodeDefinitionNotInCandidates,
    |f| {
        let picked = perennial_core_store::workflow_engine::graph_runtime::GraphTaskNodeSpec {
            candidates:
                perennial_core_store::workflow_engine::call_candidates::CallCandidates::Among(vec![
                    "another.task".to_owned(),
                ]),
            ..perennial_core_store::workflow_engine::graph_runtime::GraphTaskNodeSpec::new("t.a")
        };
        set_blueprint(
            &mut f,
            bp(
                vec![GraphNodeSpec::task(1, "n1".to_owned(), picked, vec![])],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

/// Gives the fixture a graph whose one task node names `queue`.
fn set_node_queue(f: &mut Fixture, queue: &str) {
    let spec = GraphTaskNodeSpec {
        queue_override: Some(queue.to_owned()),
        ..GraphTaskNodeSpec::new("t.a")
    };
    set_blueprint(
        f,
        bp(
            vec![GraphNodeSpec::task(1, "n1".to_owned(), spec, vec![])],
            GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        ),
    );
}

#[test]
fn a_node_queue_that_a_definition_names_has_no_problem() {
    let mut fixture = Fixture::clean();
    set_node_queue(&mut fixture, "low");
    assert_eq!(fixture.problems(), Vec::new());
}

rule_case!(
    a_node_queue_that_no_definition_names_is_node_queue_not_in_definitions,
    NodeQueueNotInDefinitions,
    |f| {
        set_node_queue(&mut f, "bulk");
    }
);

rule_case!(
    a_node_task_outside_the_step_definitions_is_node_definition_not_in_definitions,
    NodeDefinitionNotInDefinitions,
    |f| {
        f.defs.workflow_versions[0].step_definitions.clear();
    }
);

rule_case!(
    a_static_input_above_the_stored_limit_is_node_input_too_large,
    NodeInputTooLarge,
    |f| {
        let mut big = GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]);
        if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
            &mut big.kind
        {
            let mut input = vec![0];
            input.extend_from_slice(b"{\"a\":\"");
            input.extend(vec![b'x'; 2_000_000]);
            input.extend_from_slice(b"\"}");
            spec.static_input = Some(input);
        }
        set_blueprint(
            &mut f,
            bp(
                vec![big],
                GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_sleep_longer_than_the_run_deadline_is_sleep_longer_than_deadline,
    SleepLongerThanDeadline,
    |f| {
        let sleep = GraphNodeSpec::sleep(
            1,
            "s",
            GraphTimerTarget::after_duration(Duration::from_secs(7_200)),
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![sleep],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_signal_wait_for_an_undeclared_signal_is_signal_not_declared,
    SignalNotDeclared,
    |f| {
        let wait = GraphNodeSpec::signal_wait(
            1,
            "w",
            GraphSignalWaitNodeSpec {
                signal_name: "nope".to_owned(),
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                until: GraphTimerTarget::after_duration(Duration::from_secs(5)),
                publish_as: None,
            },
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![wait],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_published_name_the_workflow_does_not_declare_is_published_value_not_declared,
    PublishedValueNotDeclared,
    |f| {
        let mut publishing = GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]);
        if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
            &mut publishing.kind
        {
            spec.publish_as = Some("other".to_owned());
        }
        set_blueprint(
            &mut f,
            bp(
                vec![publishing],
                GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

fn hook(task_name: &str) -> HookTargetSpec {
    HookTargetSpec::Task {
        task_name: task_name.to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    }
}

rule_case!(
    nine_run_hooks_are_end_hook_count_above_maximum,
    EndHookCountAboveMaximum,
    |f| {
        f.defs.workflow_versions[0].run_hooks = (0..9).map(|_| hook("t.b")).collect();
    }
);

rule_case!(
    a_priority_above_100_is_value_out_of_bound,
    ValueOutOfBound,
    |f| {
        f.defs.workflow_versions[0].wake_up_priority = 101;
    }
);

fn limit(name: &str, scope: RunLimitScope) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 3,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: match scope {
            RunLimitScope::InputField => Some("k".to_owned()),
            RunLimitScope::WholeLimit | RunLimitScope::CreatingRun => None,
        },
        scope,
    }
}

fn bind(name: &str, scope: RunLimitScope) -> Option<RunLimitBinding> {
    Some(RunLimitBinding {
        limit_name: name.to_owned(),
        scope,
    })
}

rule_case!(
    a_limit_whose_runs_wait_on_themselves_is_run_limit_wait_cycle,
    RunLimitWaitCycle,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::WholeLimit)];
        f.defs.tasks[0].set_run_limit(bind("lim", RunLimitScope::WholeLimit));
        f.defs.workflow_versions[0].run_limit = bind("lim", RunLimitScope::WholeLimit);
    }
);

/// The problems of a fixture whose workflow versions (`wf.g` graph at 0, `wf.d` durable function at 1) wait as
/// `graph_waits` and `durable_waits` say, with the limits `limits` and the holders `holders`.
fn wait_cycle_problems(
    limits: Vec<RunLimitDeclaration>,
    task_a_limit: Option<(&str, RunLimitScope)>,
    holders: [Option<(&str, RunLimitScope)>; 2],
    graph_waits: Vec<WaitTarget>,
    durable_waits: Vec<WaitTarget>,
    durable_observes: Vec<WaitTarget>,
) -> Vec<CheckProblemCode> {
    let mut fixture = Fixture::clean();
    fixture.defs.run_limits = limits;
    fixture.defs.tasks[0].set_run_limit(task_a_limit.and_then(|(name, scope)| bind(name, scope)));
    for (index, holder) in holders.into_iter().enumerate() {
        fixture.defs.workflow_versions[index].run_limit =
            holder.and_then(|(name, scope)| bind(name, scope));
    }
    fixture.defs.workflow_versions[0].step_definitions = graph_waits;
    fixture.defs.workflow_versions[1].step_definitions = durable_waits;
    fixture.defs.workflow_versions[1]
        .observed_definitions_mut()
        .extend(durable_observes);
    fixture.problems()
}

fn wait_cycle_found(problems: &[CheckProblemCode]) -> bool {
    problems.contains(&CheckProblemCode::RunLimitWaitCycle)
}

fn waits_for_workflow(name: &str) -> WaitTarget {
    WaitTarget::Workflow(name.to_owned())
}

#[test]
fn an_unlimited_workflow_that_waits_for_a_limited_one_is_not_a_wait_cycle() {
    let problems = wait_cycle_problems(
        vec![limit("lim", RunLimitScope::WholeLimit)],
        None,
        [Some(("lim", RunLimitScope::WholeLimit)), None],
        vec![WaitTarget::Task("t.a".to_owned())],
        vec![waits_for_workflow("wf.g")],
        vec![],
    );
    assert!(!wait_cycle_found(&problems), "{problems:?}");
}

#[test]
fn a_limited_workflow_that_waits_for_the_unlimited_workflow_that_waits_for_it_is_a_wait_cycle() {
    let problems = wait_cycle_problems(
        vec![limit("lim", RunLimitScope::WholeLimit)],
        None,
        [Some(("lim", RunLimitScope::WholeLimit)), None],
        vec![waits_for_workflow("wf.d")],
        vec![waits_for_workflow("wf.g")],
        vec![],
    );
    assert!(wait_cycle_found(&problems), "{problems:?}");
}

#[test]
fn a_limit_that_leads_back_to_itself_through_an_unlimited_workflow_is_a_wait_cycle() {
    let problems = wait_cycle_problems(
        vec![limit("lim", RunLimitScope::WholeLimit)],
        Some(("lim", RunLimitScope::WholeLimit)),
        [Some(("lim", RunLimitScope::WholeLimit)), None],
        vec![waits_for_workflow("wf.d")],
        vec![WaitTarget::Task("t.a".to_owned())],
        vec![],
    );
    assert!(wait_cycle_found(&problems), "{problems:?}");
}

#[test]
fn a_creating_run_limit_on_a_workflow_that_starts_itself_is_not_a_wait_cycle() {
    let problems = wait_cycle_problems(
        vec![limit("lim", RunLimitScope::CreatingRun)],
        None,
        [None, Some(("lim", RunLimitScope::CreatingRun))],
        vec![WaitTarget::Task("t.a".to_owned())],
        vec![waits_for_workflow("wf.d")],
        vec![],
    );
    assert!(!wait_cycle_found(&problems), "{problems:?}");
}

#[test]
fn a_creating_run_limit_on_a_workflow_that_observes_itself_is_a_wait_cycle() {
    let problems = wait_cycle_problems(
        vec![limit("lim", RunLimitScope::CreatingRun)],
        None,
        [None, Some(("lim", RunLimitScope::CreatingRun))],
        vec![WaitTarget::Task("t.a".to_owned())],
        vec![],
        vec![waits_for_workflow("wf.d")],
    );
    assert!(wait_cycle_found(&problems), "{problems:?}");
}

rule_case!(
    a_limited_workflow_with_no_deadline_is_limited_workflow_without_deadline,
    LimitedWorkflowWithoutDeadline,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::WholeLimit)];
        f.defs.workflow_versions[0].run_limit = bind("lim", RunLimitScope::WholeLimit);
        f.defs.workflow_versions[0].run_deadline = WorkflowRunDeadline::NoDeadline;
    }
);

#[test]
fn a_refusing_limited_workflow_with_no_deadline_is_not_a_problem() {
    let mut fixture = Fixture::clean();
    let mut refusing = limit("lim", RunLimitScope::WholeLimit);
    refusing.when_full = RunLimitWhenFull::Refuse;
    fixture.defs.run_limits = vec![refusing];
    fixture.defs.workflow_versions[0].run_limit = bind("lim", RunLimitScope::WholeLimit);
    fixture.defs.workflow_versions[0].run_deadline = WorkflowRunDeadline::NoDeadline;
    let problems = fixture.problems();
    assert!(
        !problems.contains(&CheckProblemCode::LimitedWorkflowWithoutDeadline),
        "{problems:?}"
    );
}

rule_case!(
    the_end_request_on_a_durable_function_is_signal_name_reserved,
    SignalNameReserved,
    |f| {
        f.defs.workflows[1].signals = vec![SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        }];
    }
);

rule_case!(
    the_end_request_on_a_graph_is_signal_name_reserved,
    SignalNameReserved,
    |f| {
        f.defs.workflows[0].signals.push(SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        });
    }
);

rule_case!(
    a_lower_case_error_code_is_error_code_text_invalid,
    ErrorCodeTextInvalid,
    |f| {
        f.defs.error_codes.push("lower".to_owned());
    }
);

rule_case!(
    an_error_code_twice_is_error_code_repeated,
    ErrorCodeRepeated,
    |f| {
        f.defs.error_codes.push("MY_ERROR".to_owned());
    }
);

rule_case!(
    a_built_in_name_as_an_error_code_is_error_code_reserved,
    ErrorCodeReserved,
    |f| {
        f.defs.error_codes.push("WORKFLOW_STOPPED".to_owned());
    }
);

rule_case!(
    a_catalog_code_name_outside_the_four_families_as_an_error_code_is_error_code_reserved,
    ErrorCodeReserved,
    |f| {
        f.defs
            .error_codes
            .push("ATTEMPT_LOST_WITH_WORKER".to_owned());
    }
);

/// A retry policy of `max_attempts` attempts on `codes`, with a fixed wait of
/// one minute.
fn retry_on(codes: Vec<RetryCodeDeclaration>, max_attempts: DeclaredNumber) -> DeclaredTaskRetry {
    DeclaredTaskRetry::RetryOn {
        codes,
        max_attempts,
        jitter_percent: 0.into(),
        backoff: DeclaredBackoff::Fixed {
            intervals_micros: vec![60_000_000.into()],
        },
    }
}

fn retry_check(task: &str, declared: &[&str], codes: Vec<RetryCodeDeclaration>) -> TaskFacts {
    TaskFacts {
        task_name: task.to_owned(),
        timeout: Duration::from_secs(30),
        declared_error_codes: declared.iter().map(|code| (*code).to_owned()).collect(),
        retry: retry_on(codes, 3.into()),
    }
}

fn declared(code: &str) -> RetryCodeDeclaration {
    RetryCodeDeclaration::Declared(code.to_owned())
}

/// The problems of the clean fixture whose one task declares a retry policy
/// of `max_attempts` attempts.
fn attempts_problems(max_attempts: i64) -> Vec<CheckProblemCode> {
    let mut fixture = Fixture::clean();
    fixture.task_facts = vec![TaskFacts {
        task_name: "t.a".to_owned(),
        timeout: Duration::from_secs(30),
        declared_error_codes: vec!["MY_ERROR".to_owned()],
        retry: retry_on(vec![declared("MY_ERROR")], max_attempts.into()),
    }];
    fixture.problems()
}

#[test]
fn retry_attempts_outside_2_to_32767_are_value_out_of_bound() {
    use perennial_core_model::core::task::options::{
        RETRY_POLICY_ATTEMPTS_MAXIMUM, RETRY_POLICY_ATTEMPTS_MINIMUM,
    };
    for refused in [
        i64::MIN,
        -5,
        0,
        RETRY_POLICY_ATTEMPTS_MINIMUM - 1,
        RETRY_POLICY_ATTEMPTS_MAXIMUM + 1,
        40_000,
        i64::MAX,
    ] {
        assert_eq!(
            attempts_problems(refused),
            vec![CheckProblemCode::ValueOutOfBound],
            "{refused}"
        );
    }
    for accepted in [RETRY_POLICY_ATTEMPTS_MINIMUM, RETRY_POLICY_ATTEMPTS_MAXIMUM] {
        assert_eq!(attempts_problems(accepted), Vec::new(), "{accepted}");
    }
}

rule_case!(
    a_retry_code_that_the_task_does_not_declare_is_retry_code_not_declared_by_task,
    RetryCodeNotDeclaredByTask,
    |f| {
        f.task_facts = vec![retry_check("t.a", &[], vec![declared("MY_ERROR")])];
    }
);

rule_case!(
    a_built_in_code_that_a_retry_never_names_is_retry_code_not_declared_by_task,
    RetryCodeNotDeclaredByTask,
    |f| {
        let code = RetryCodeDeclaration::BuiltIn(BuiltInCode::StepInputRefused);
        f.task_facts = vec![retry_check("t.a", &[], vec![code])];
    }
);

rule_case!(
    a_retry_policy_that_names_the_unhandled_maybe_outcome_is_retry_on_unhandled_maybe_outcome,
    RetryOnUnhandledMaybeOutcome,
    |f| {
        let code = RetryCodeDeclaration::BuiltIn(BuiltInCode::UnhandledMaybeOutcome);
        f.task_facts = vec![retry_check("t.a", &[], vec![code])];
    }
);

rule_case!(
    a_retry_code_named_twice_is_retry_code_named_twice,
    RetryCodeNamedTwice,
    |f| {
        f.task_facts = vec![retry_check(
            "t.a",
            &["MY_ERROR"],
            vec![declared("MY_ERROR"), declared("MY_ERROR")],
        )];
    }
);

rule_case!(
    a_retry_policy_that_names_no_code_is_retry_policy_has_no_codes,
    RetryPolicyHasNoCodes,
    |f| {
        f.task_facts = vec![retry_check("t.a", &[], Vec::new())];
    }
);

rule_case!(
    a_crash_retry_without_every_process_loss_code_is_certain_crash_retry_without_loss_codes,
    CertainCrashRetryWithoutLossCodes,
    |f| {
        let crash = RetryCodeDeclaration::BuiltIn(BuiltInCode::AttemptCrashedItsChildProcess);
        f.task_facts = vec![retry_check("t.a", &[], vec![crash])];
    }
);

rule_case!(
    a_memory_limit_retry_without_every_process_loss_code_is_certain_crash_retry_without_loss_codes,
    CertainCrashRetryWithoutLossCodes,
    |f| {
        let memory = RetryCodeDeclaration::BuiltIn(BuiltInCode::AttemptPassedChildMemoryLimit);
        f.task_facts = vec![retry_check("t.a", &[], vec![memory])];
    }
);

rule_case!(an_empty_task_name_is_name_invalid, NameInvalid, |f| {
    f.defs.tasks[1].name = String::new();
});

rule_case!(
    a_queue_name_with_a_nul_character_is_name_text_invalid,
    NameTextInvalid,
    |f| {
        f.defs.queues = vec![queue_of("a\0b", 5, None)];
    }
);

rule_case!(
    a_hook_on_an_unlisted_task_is_definition_referenced_not_listed,
    DefinitionReferencedNotListed,
    |f| {
        f.defs.workflow_versions[0].run_hooks = vec![hook("t.missing")];
    }
);

/// The problems with the number of check inputs of the clean graph, whose
/// builder answers are those of the fixture.
fn problems_of_check_inputs(check_input_count: usize) -> Vec<CheckProblemCode> {
    let mut fixture = Fixture::clean();
    fixture.declared_edits.push(Box::new(move |declared| {
        declared.workflow_versions[0].body = DeclaredVersionBody::Graph { check_input_count };
    }));
    codes_of(fixture)
}

#[test]
fn a_graph_has_1_to_100_check_inputs() {
    assert_eq!(problems_of_check_inputs(1), Vec::new());
    assert_eq!(
        problems_of_check_inputs(GRAPH_CHECK_INPUT_MAXIMUM),
        Vec::new()
    );
    assert_eq!(
        problems_of_check_inputs(0),
        vec![CheckProblemCode::ValueOutOfBound]
    );
    assert_eq!(
        problems_of_check_inputs(GRAPH_CHECK_INPUT_MAXIMUM + 1),
        vec![CheckProblemCode::DefinitionListAboveMaximum]
    );
}

#[test]
fn a_list_of_definitions_above_its_maximum_is_one_problem_that_names_the_list() {
    let mut fixture = Fixture::clean();
    let listed = fixture.defs.tasks.len();
    fixture.defs.tasks.extend(
        (listed..=DEFINITION_LIST_MAXIMUM)
            .map(|index| task(&format!("t.more_{index}"), ExecutionMode::SharedAsync)),
    );
    let Err(invalid) = fixture.checked() else {
        panic!("the check refuses {} tasks", DEFINITION_LIST_MAXIMUM + 1);
    };
    let [problem] = invalid.problems.problems() else {
        panic!("one problem: {:?}", invalid.problems.problems().len());
    };
    assert_eq!(problem.code, CheckProblemCode::DefinitionListAboveMaximum);
    assert_eq!(
        problem.detail.as_str(),
        "`tasks` has 10001 entries; the maximum is 10000"
    );
}

rule_case!(
    a_step_list_above_the_maximum_is_definition_list_above_maximum,
    DefinitionListAboveMaximum,
    |f| {
        f.defs.workflow_versions[0].step_definitions = (0..1_001)
            .map(|index| WaitTarget::Task(format!("t.{index}")))
            .collect();
    }
);

rule_case!(
    a_body_with_no_definition_is_definition_not_listed,
    DefinitionNotListed,
    |f| {
        let mut with_extra = clean_definitions();
        with_extra
            .tasks
            .push(task("t.extra", ExecutionMode::Isolated));
        f.code = Some(code_of(&with_extra));
    }
);

rule_case!(
    a_definition_with_no_body_is_implementation_not_listed,
    ImplementationNotListed,
    |f| {
        f.code = Some(code_of(&clean_definitions()));
        f.defs.tasks.push(task("t.nobody", ExecutionMode::Isolated));
    }
);

rule_case!(
    a_task_listed_twice_is_task_name_repeated,
    TaskNameRepeated,
    |f| {
        f.defs.tasks.push(task("t.a", ExecutionMode::SharedAsync));
    }
);

rule_case!(
    a_version_listed_twice_is_workflow_version_listed_twice,
    WorkflowVersionListedTwice,
    |f| {
        let again = f.defs.workflow_versions[0].clone();
        f.defs.workflow_versions.push(again);
    }
);

rule_case!(
    a_signal_declared_twice_is_signal_name_repeated,
    SignalNameRepeated,
    |f| {
        f.defs.workflows[0].signals.push(SignalDeclaration {
            name: "go".to_owned(),
            buffer_limit: 2,
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        });
    }
);

rule_case!(
    a_signal_declared_with_two_buffer_limits_is_signal_buffer_limit_conflict,
    SignalBufferLimitConflict,
    |f| {
        f.defs.workflows[0].signals.push(SignalDeclaration {
            name: "go".to_owned(),
            buffer_limit: 3,
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
        });
    }
);

rule_case!(
    a_signal_declared_with_two_match_key_rules_is_signal_match_key_rule_conflict,
    SignalMatchKeyRuleConflict,
    |f| {
        f.defs.workflows[0].signals.push(SignalDeclaration {
            name: "go".to_owned(),
            buffer_limit: 2,
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::Required,
        });
    }
);

rule_case!(
    a_published_name_twice_is_published_value_name_repeated,
    PublishedValueNameRepeated,
    |f| {
        f.defs.workflows[0]
            .published_value_names
            .push("out".to_owned());
    }
);

rule_case!(
    a_run_limit_declared_twice_is_run_limit_name_repeated,
    RunLimitNameRepeated,
    |f| {
        f.defs.run_limits = vec![
            limit("lim", RunLimitScope::WholeLimit),
            limit("lim", RunLimitScope::WholeLimit),
        ];
    }
);

fn schedule(name: &str, input: Vec<u8>) -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        name: name.to_owned(),
        target: ScheduleTargetSpec::Task {
            task_name: "t.b".to_owned(),
            priority: None,
            deadline_after: None,
            retention: RetentionKind::Forever,
        },
        pattern: perennial_core_model::core::SchedulePattern::Interval(
            perennial_core_model::core::IntervalSchedule {
                every: std::time::Duration::from_secs(60),
            },
        ),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input,
    }
}

rule_case!(
    a_schedule_declared_twice_is_schedule_name_repeated,
    ScheduleNameRepeated,
    |f| {
        f.defs.code_schedules =
            perennial_core_model::core::declarations::CodeSchedules::test_set(vec![
                schedule("s", Vec::new()),
                schedule("s", Vec::new()),
            ]);
        f.scheduler = SchedulerSettings::RunScheduler {
            check_interval: std::time::Duration::from_secs(5),
        };
    }
);

/// The findings of the config of `fixture`, and whether its worker runs the
/// scheduler. A fixture with no worker runs none.
fn config_findings_of(fixture: Fixture) -> (Vec<crate::check::CheckProblem>, bool) {
    use perennial_core_model::worker_manifest::SchedulerChoice;
    let checked = fixture
        .checked()
        .unwrap_or_else(|invalid| panic!("a finding refuses nothing: {:?}", invalid.problems));
    let runs_the_scheduler = match checked.config().worker() {
        perennial_core_operations::client_calls::config::CheckedWorker::Worker(manifest) => {
            match manifest.scheduler {
                SchedulerChoice::RunScheduler { .. } => true,
                SchedulerChoice::NoScheduler => false,
            }
        }
        perennial_core_operations::client_calls::config::CheckedWorker::NoWorker => false,
    };
    (checked.config_findings().to_vec(), runs_the_scheduler)
}

/// Two schedules in the set `test-set`.
fn two_schedules() -> perennial_core_model::core::declarations::CodeSchedules {
    perennial_core_model::core::declarations::CodeSchedules::test_set(vec![
        schedule("s", b"{}".to_vec()),
        schedule("t", b"{}".to_vec()),
    ])
}

#[test]
fn a_worker_with_schedules_and_no_scheduler_is_the_finding_worker_has_no_scheduler() {
    let mut fixture = Fixture::clean();
    fixture.defs.code_schedules = two_schedules();

    let (findings, runs_the_scheduler) = config_findings_of(fixture);

    let [finding] = findings.as_slice() else {
        panic!("one finding for the worker: {findings:?}");
    };
    assert_eq!(finding.code, CheckProblemCode::WorkerHasNoScheduler);
    assert_eq!(finding.severity, crate::check::CheckSeverity::Finding);
    assert_eq!(
        finding.subject.as_str(),
        format!("worker profile {}", clean_worker().name)
    );
    assert_eq!(
        finding.detail.as_str(),
        "the schedule set test-set lists 2 schedule(s), and the app has no scheduler: they do \
         not fire on this worker"
    );
    assert!(!runs_the_scheduler, "the schedules turn no scheduler on");
}

#[test]
fn a_worker_with_a_scheduler_or_with_no_schedule_and_an_app_with_no_worker_have_no_finding() {
    use WorkerPresence::{Absent, Present};
    let scheduler = SchedulerSettings::with_defaults();
    let empty = || perennial_core_model::core::declarations::CodeSchedules::test_set(Vec::new());
    let none = SchedulerSettings::NoScheduler;
    let cases = [
        ("a scheduler", two_schedules(), scheduler, Present, true),
        (
            "no set",
            perennial_core_model::core::declarations::CodeSchedules::NoSet,
            none,
            Present,
            false,
        ),
        ("an empty set", empty(), none, Present, false),
        ("no worker", two_schedules(), none, Absent, false),
    ];
    for (case, code_schedules, scheduler, worker_presence, runs) in cases {
        let mut fixture = Fixture::clean();
        fixture.defs.code_schedules = code_schedules;
        fixture.scheduler = scheduler;
        fixture.worker_presence = worker_presence;
        assert_eq!(config_findings_of(fixture), (Vec::new(), runs), "{case}");
    }
}

/// A list of problems that refuses `create` holds the problems alone.
#[test]
fn the_finding_of_the_scheduler_is_not_in_the_list_that_refuses_create() {
    let mut fixture = Fixture::clean();
    fixture.defs.code_schedules = two_schedules();
    fixture.worker.isolated = IsolatedProcessesSettings::NoProcesses;
    fixture.worker.shared_async = SharedProcessesSettings::NoProcesses;
    fixture.worker.shared_thread = SharedProcessesSettings::NoProcesses;
    let problems = fixture.problems();
    assert!(
        problems.contains(&CheckProblemCode::WorkerHasNoChildProcesses),
        "{problems:?}"
    );
    assert!(
        !problems.contains(&CheckProblemCode::WorkerHasNoScheduler),
        "{problems:?}"
    );
}

#[test]
fn a_schedule_set_name_outside_its_bound_is_one_name_invalid() {
    for (name, expected) in [
        ("s".repeat(255), Vec::new()),
        ("s".repeat(256), vec![CheckProblemCode::NameInvalid]),
        (String::new(), vec![CheckProblemCode::NameInvalid]),
    ] {
        let mut fixture = Fixture::clean();
        fixture.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::Set(
            perennial_core_model::core::declarations::ScheduleSetDeclaration {
                name: name.clone(),
                schedules: Vec::new(),
            },
        );
        assert_eq!(
            fixture.problems(),
            expected,
            "a name of {} bytes",
            name.len()
        );
    }
}

/// The texts that are no IANA time zone name: an unknown name, an offset, a
/// name of the wrong case, and the empty text.
const NOT_TIME_ZONE_NAMES: [&str; 4] = ["Nope/Zone", "+05:00", "europe/berlin", ""];

#[test]
fn a_schedule_time_zone_that_is_no_iana_name_is_time_zone_unknown() {
    for time_zone in NOT_TIME_ZONE_NAMES {
        let mut f = Fixture::clean();
        let mut declared = schedule("s", Vec::new());
        declared.time_zone = time_zone.to_owned();
        f.defs.code_schedules =
            perennial_core_model::core::declarations::CodeSchedules::test_set(vec![declared]);
        f.scheduler = SchedulerSettings::RunScheduler {
            check_interval: std::time::Duration::from_secs(5),
        };
        let found = f.problems();
        assert!(
            found.contains(&CheckProblemCode::TimeZoneUnknown),
            "time zone {time_zone:?}: expected TIME_ZONE_UNKNOWN in {found:?}"
        );
    }
}

#[test]
fn a_schedule_interval_with_a_part_below_a_second_is_duration_not_whole_seconds() {
    let mut f = Fixture::clean();
    let mut declared = schedule("s", Vec::new());
    declared.pattern = perennial_core_model::core::config::SchedulePattern::Interval(
        perennial_core_model::core::config::IntervalSchedule {
            every: std::time::Duration::from_millis(1500),
        },
    );
    f.defs.code_schedules =
        perennial_core_model::core::declarations::CodeSchedules::test_set(vec![declared]);
    f.scheduler = SchedulerSettings::RunScheduler {
        check_interval: std::time::Duration::from_secs(5),
    };
    let found = f.problems();
    assert!(
        found.contains(&CheckProblemCode::DurationNotWholeSeconds),
        "expected DURATION_NOT_WHOLE_SECONDS in {found:?}"
    );
}

/// One schedule pattern text and the code that its refusal has.
const PATTERN_TEXT_CODES: [(&str, CheckProblemCode); 6] = [
    (
        "not a valid cron",
        CheckProblemCode::CronExpressionMalformed,
    ),
    ("* * * *", CheckProblemCode::CronExpressionMalformed),
    ("*/x * * * *", CheckProblemCode::CronExpressionMalformed),
    ("99 * * * *", CheckProblemCode::ValueOutOfBound),
    (
        r#"{"kind":"interval","every":"PT1.5S"}"#,
        CheckProblemCode::DurationNotWholeSeconds,
    ),
    (
        r#"{"kind":"interval","every":"PT0S"}"#,
        CheckProblemCode::ValueOutOfBound,
    ),
];

#[test]
fn each_refused_schedule_pattern_text_has_the_code_of_its_cause() {
    for (text, code) in PATTERN_TEXT_CODES {
        let found = super::schedule_pattern_text_problems([("s".to_owned(), text.to_owned())]);
        assert_eq!(found.len(), 1, "text {text:?}: {found:?}");
        assert_eq!(found[0].code, code, "text {text:?}: {found:?}");
    }
}

#[test]
fn a_schedule_pattern_text_that_parses_has_no_problem() {
    for text in ["0 9 * * 1-5", r#"{"kind":"interval","every":"PT30S"}"#] {
        let found = super::schedule_pattern_text_problems([("s".to_owned(), text.to_owned())]);
        assert!(found.is_empty(), "text {text:?}: {found:?}");
    }
}

/// The problems of definitions with one schedule of the pattern `text`.
fn problems_of_a_pattern(text: String) -> Vec<CheckProblemCode> {
    let mut f = Fixture::clean();
    f.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![schedule("s", Vec::new())],
    );
    f.declared_edits.push(Box::new(move |declared| {
        for schedule in declared.code_schedules.listed_mut() {
            schedule.pattern_text = text.clone();
        }
    }));
    f.scheduler = SchedulerSettings::RunScheduler {
        check_interval: std::time::Duration::from_secs(5),
    };
    f.problems()
}

/// The registration stores the JSON form of a pattern: 282 bytes for the 14
/// bytes of this expression. The bound of the expression is not the bound of its
/// stored form.
#[test]
fn a_cron_expression_whose_stored_form_is_longer_than_the_bound_of_an_expression_passes() {
    assert_eq!(
        problems_of_a_pattern("0 9 1,15 * 1-5".to_owned()),
        Vec::new()
    );
}

/// The declared JSON text leaves out the step of each range, and the stored form
/// names it: a text below the bound has a stored form above it.
#[test]
fn a_pattern_whose_stored_form_the_registration_refuses_is_a_problem_of_its_schedule() {
    let ranges = [r#"{"kind":"range","start":1,"end":5}"#; 200].join(",");
    let every = r#"[{"kind":"every"}]"#;
    let text = format!(
        r#"{{"kind":"cron","minute":[{ranges}],"hour":{every},"month":{every},"day":{{"kind":"every_day"}}}}"#
    );
    assert!(text.len() < perennial_core_model::core::schedule_times::STORED_PATTERN_MAX_BYTES);
    assert_eq!(
        problems_of_a_pattern(text),
        vec![CheckProblemCode::ValueOutOfBound]
    );
}

#[test]
fn a_schedule_time_zone_that_is_an_iana_name_passes_the_check() {
    for time_zone in ["UTC", "Europe/Berlin", "America/New_York"] {
        let mut f = Fixture::clean();
        let mut declared = schedule("s", Vec::new());
        declared.time_zone = time_zone.to_owned();
        f.defs.code_schedules =
            perennial_core_model::core::declarations::CodeSchedules::test_set(vec![declared]);
        f.scheduler = SchedulerSettings::RunScheduler {
            check_interval: std::time::Duration::from_secs(5),
        };
        assert_eq!(f.problems(), Vec::new(), "time zone {time_zone:?}");
    }
}

rule_case!(
    a_schedule_of_a_workflow_version_that_the_definitions_do_not_list_is_definition_referenced_not_listed,
    DefinitionReferencedNotListed,
    |f| {
        let mut declared = schedule("s", Vec::new());
        declared.target = ScheduleTargetSpec::Workflow {
            workflow_name: "wf.g".to_owned(),
            version: 30_000,
            retention: RetentionKind::Forever,
        };
        f.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(vec![declared]);
        f.scheduler = SchedulerSettings::RunScheduler {
            check_interval: std::time::Duration::from_secs(5),
        };
    }
);

rule_case!(
    a_schedule_input_above_the_stored_limit_is_schedule_input_too_large,
    ScheduleInputTooLarge,
    |f| {
        f.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
            vec![schedule("s", vec![0; 2_000_000])],
        );
    }
);

fn fixture_with_keyed_schedule(input: &[u8]) -> Fixture {
    let mut f = Fixture::clean();
    let mut lim = limit("lim.tenant", RunLimitScope::InputField);
    lim.key_field = Some("tenant".to_owned());
    f.defs.run_limits.push(lim);
    if let Some(task) = f.defs.tasks.iter_mut().find(|t| t.name == "t.b") {
        if let perennial_core_model::core::declarations::TaskPlacement::Queued {
            run_limit, ..
        } = &mut task.placement
        {
            *run_limit = Some(RunLimitBinding {
                limit_name: "lim.tenant".to_owned(),
                scope: RunLimitScope::InputField,
            });
        }
    }
    f.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![schedule("s", input.to_vec())],
    );
    f.scheduler = SchedulerSettings::RunScheduler {
        check_interval: std::time::Duration::from_secs(5),
    };
    f
}

#[test]
fn a_schedule_without_the_limit_key_field_is_refused() {
    let f = fixture_with_keyed_schedule(br#"{"other":"acme"}"#);
    let Err(invalid) = f.checked() else {
        panic!("a schedule without its target's limit key field must be refused");
    };
    assert!(
        invalid.problems.problems().iter().any(|p| {
            p.code == CheckProblemCode::ScheduleLimitKeyInvalid
                && p.subject.as_str() == "schedule s key field tenant"
        }),
        "expected SCHEDULE_LIMIT_KEY_INVALID on 'schedule s key field tenant', got {:?}",
        invalid.problems.problems()
    );
}

#[test]
fn a_schedule_with_a_non_canonical_limit_key_value_is_refused() {
    for input in [
        br#"{"tenant":1.5}"#.as_slice(),
        br#"{"tenant":-0}"#.as_slice(),
        br#"{"tenant":true}"#.as_slice(),
        br#"{"tenant":null}"#.as_slice(),
        br#"{"tenant":9223372036854775808}"#.as_slice(),
    ] {
        let f = fixture_with_keyed_schedule(input);
        let Err(invalid) = f.checked() else {
            panic!(
                "non-canonical key value {:?} must be refused",
                std::str::from_utf8(input)
            );
        };
        assert!(
            invalid.problems.problems().iter().any(|p| {
                p.code == CheckProblemCode::ScheduleLimitKeyInvalid
                    && p.subject.as_str() == "schedule s key field tenant"
            }),
            "expected SCHEDULE_LIMIT_KEY_INVALID for {:?}, got {:?}",
            std::str::from_utf8(input),
            invalid.problems.problems()
        );
    }
}

rule_case!(
    a_hook_that_leads_back_is_end_hook_cycle,
    EndHookCycle,
    |f| {
        f.defs.workflow_versions[0].run_hooks = vec![HookTargetSpec::WorkflowVersion {
            workflow_name: "wf.g".to_owned(),
            version: 1,
        }];
    }
);

fn workflow_hook(workflow_name: &str) -> HookTargetSpec {
    HookTargetSpec::WorkflowVersion {
        workflow_name: workflow_name.to_owned(),
        version: 1,
    }
}

/// The subject and the detail of each `END_HOOK_CYCLE` of `fixture`.
fn end_hook_cycles(fixture: Fixture) -> Vec<(String, String)> {
    match fixture.checked() {
        Ok(_) => Vec::new(),
        Err(invalid) => invalid
            .problems
            .problems()
            .iter()
            .filter(|problem| problem.code == CheckProblemCode::EndHookCycle)
            .map(|problem| {
                (
                    problem.subject.as_str().to_owned(),
                    problem.detail.as_str().to_owned(),
                )
            })
            .collect(),
    }
}

/// Gives the graph `wf.g` one node that starts `wf.d` with `spec`.
fn start_the_durable_child(fixture: &mut Fixture, spec: GraphChildNodeSpec) {
    fixture.defs.workflow_versions[0]
        .step_definitions
        .push(WaitTarget::Workflow("wf.d".to_owned()));
    set_blueprint(
        fixture,
        bp(
            vec![GraphNodeSpec::child(1, "child", spec, vec![])],
            GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        ),
    );
}

#[test]
fn run_hooks_that_lead_back_name_the_way_for_each_version() {
    let mut fixture = Fixture::clean();
    fixture.defs.workflow_versions[0].run_hooks = vec![workflow_hook("wf.d")];
    fixture.defs.workflow_versions[1].run_hooks = vec![workflow_hook("wf.g")];
    let (graph, durable) = ("workflow wf.g version 1", "workflow wf.d version 1");
    // The order of every check report (`merge_problems`): the code, then the subject. It is
    // not the order of the definitions, where the graph stands first.
    assert_eq!(
        end_hook_cycles(fixture),
        vec![
            (
                durable.to_owned(),
                format!("its end hooks lead back to it: {durable} -> {graph} -> {durable}"),
            ),
            (
                graph.to_owned(),
                format!("its end hooks lead back to it: {graph} -> {durable} -> {graph}"),
            ),
        ]
    );
}

#[test]
fn a_hook_of_a_task_node_that_leads_back_is_end_hook_cycle() {
    let mut fixture = Fixture::clean();
    let mut spec = GraphTaskNodeSpec::new("t.a");
    spec.end_hooks = vec![workflow_hook("wf.g")];
    set_blueprint(
        &mut fixture,
        bp(
            vec![GraphNodeSpec::task(1, "a", spec, vec![])],
            GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        ),
    );
    assert_eq!(
        end_hook_cycles(fixture),
        vec![(
            "workflow wf.g version 1".to_owned(),
            "its end hooks lead back to it: workflow wf.g version 1 -> workflow wf.g version 1"
                .to_owned(),
        )]
    );
}

#[test]
fn a_hook_of_a_child_node_that_leads_back_is_end_hook_cycle() {
    let mut fixture = Fixture::clean();
    let mut spec = GraphChildNodeSpec::new("wf.d");
    spec.end_hooks = vec![workflow_hook("wf.g")];
    start_the_durable_child(&mut fixture, spec);
    assert_eq!(
        end_hook_cycles(fixture),
        vec![(
            "workflow wf.g version 1".to_owned(),
            "its end hooks lead back to it: workflow wf.g version 1 -> workflow wf.g version 1"
                .to_owned(),
        )]
    );
}

#[test]
fn a_run_hook_of_a_child_that_starts_its_parent_is_end_hook_cycle() {
    for version in [None, Some(1)] {
        let mut fixture = Fixture::clean();
        let mut spec = GraphChildNodeSpec::new("wf.d");
        spec.version = version;
        start_the_durable_child(&mut fixture, spec);
        fixture.defs.workflow_versions[1].run_hooks = vec![workflow_hook("wf.g")];
        assert_eq!(
            end_hook_cycles(fixture),
            vec![(
                "workflow wf.d version 1".to_owned(),
                "its end hooks lead back to it: workflow wf.d version 1 -> \
                 workflow wf.g version 1 -> workflow wf.d version 1"
                    .to_owned(),
            )],
            "the child node names the version {version:?}",
        );
    }
}

#[test]
fn a_child_node_with_no_version_makes_no_edge_to_an_older_version() {
    let mut fixture = Fixture::clean();
    start_the_durable_child(&mut fixture, GraphChildNodeSpec::new("wf.d"));
    let mut newer = fixture.defs.workflow_versions[1].clone();
    newer.version = 2;
    fixture.defs.workflow_versions[1].run_hooks = vec![workflow_hook("wf.g")];
    fixture.defs.workflow_versions.push(newer);
    assert_eq!(end_hook_cycles(fixture), vec![]);
}

#[test]
fn a_hook_that_does_not_lead_back_is_not_reported() {
    let mut fixture = Fixture::clean();
    fixture.defs.workflow_versions[0].run_hooks = vec![workflow_hook("wf.d"), hook("t.b")];
    assert_eq!(end_hook_cycles(fixture), vec![]);
}

#[test]
fn a_cycle_of_child_nodes_only_is_not_end_hook_cycle() {
    let fixture = self_starting_child(&plain_json("{\"n\":1}"), vec![]);
    assert_eq!(end_hook_cycles(fixture), vec![]);
}

#[test]
fn a_target_that_a_durable_function_may_start_makes_no_end_hook_cycle() {
    let mut fixture = Fixture::clean();
    fixture.defs.workflow_versions[0].run_hooks = vec![workflow_hook("wf.d")];
    fixture.defs.workflow_versions[1]
        .step_definitions
        .push(WaitTarget::Workflow("wf.g".to_owned()));
    assert_eq!(end_hook_cycles(fixture), vec![]);
}

rule_case!(
    a_hook_on_a_task_keyed_by_a_field_is_run_limit_key_on_end_hook_target,
    RunLimitKeyOnEndHookTarget,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::InputField)];
        f.defs.tasks[1].set_run_limit(bind("lim", RunLimitScope::InputField));
        f.defs.workflow_versions[0].run_hooks = vec![hook("t.b")];
    }
);

rule_case!(
    a_binding_of_another_scope_is_run_limit_scope_invalid,
    RunLimitScopeInvalid,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::WholeLimit)];
        f.defs.tasks[1].set_run_limit(bind("lim", RunLimitScope::CreatingRun));
    }
);

rule_case!(
    a_shared_thread_wake_up_on_typescript_is_execution_mode_not_supported_by_client,
    ExecutionModeNotSupportedByClient,
    |f| {
        f.family = ClientFamily::TypeScript;
        f.defs.workflow_versions[0].execution_mode = ExecutionMode::SharedThread;
    }
);

rule_case!(
    a_blocking_body_of_a_shared_async_task_is_execution_mode_body_kind_mismatch,
    ExecutionModeBodyKindMismatch,
    |f| {
        let mut mismatched = clean_definitions();
        mismatched.tasks[0].set_execution_mode(ExecutionMode::SharedThread);
        f.code = Some(code_of(&mismatched));
    }
);

rule_case!(
    a_url_with_a_driver_suffix_is_database_url_malformed,
    DatabaseUrlMalformed,
    |f| {
        f.database_url = "mysql://u@h/d".to_owned();
    }
);

/// The workflow policy of the clean worker with `slice` as its time slice.
fn policy_with_slice(slice: Duration) -> WorkflowPolicySettings {
    WorkflowPolicySettings::Policy {
        wake_up_crash_limit: 5,
        wake_up_time_limit: Duration::from_secs(60),
        wake_up_time_slice: slice,
        linger: Duration::from_secs(2),
    }
}

rule_case!(
    a_worker_with_workflows_and_no_crash_limit_is_workflow_policy_missing,
    WorkflowPolicyMissing,
    |f| {
        f.worker.workflows = WorkflowPolicySettings::NoPolicy;
    }
);

rule_case!(
    a_worker_profile_with_no_children_is_worker_has_no_child_processes,
    WorkerHasNoChildProcesses,
    |f| {
        f.worker.isolated = IsolatedProcessesSettings::NoProcesses;
        f.worker.shared_async = SharedProcessesSettings::NoProcesses;
    }
);

rule_case!(
    a_worker_with_no_isolated_children_and_an_isolated_task_is_worker_has_no_seat_for_task_mode,
    WorkerHasNoSeatForTaskMode,
    |f| {
        f.defs.queues = vec![queue_of("default", 5, None)];
        f.worker.isolated = IsolatedProcessesSettings::NoProcesses;
    }
);

/// The clean fixture whose durable function runs on shared async seats with a
/// database step, on a worker whose shared async group has `connections`.
fn with_a_database_step(connections: DatabaseStepConnectionsSetting) -> Fixture {
    let mut fixture = Fixture::clean();
    fixture.defs.tasks.push(database_step_task("t.step"));
    let durable = fixture
        .defs
        .workflow_versions
        .iter_mut()
        .find(|version| version.workflow_name == "wf.d")
        .expect("the clean durable function");
    durable.execution_mode = ExecutionMode::SharedAsync;
    durable
        .step_definitions
        .push(WaitTarget::Task("t.step".to_owned()));
    let SharedProcessesSettings::Processes(group) = &mut fixture.worker.shared_async else {
        panic!("the clean worker has shared async child processes");
    };
    group.database_step_connections = connections;
    fixture
}

/// `database_step_connections=0` disables database steps, so a durable function
/// that runs one is refused on that group. With no setting, or with one
/// connection, the group runs it.
#[test]
fn a_database_step_on_a_group_with_no_step_connections_is_refused() {
    let refused = CheckProblemCode::WorkerHasNoDatabaseStepConnections;
    let disabled = with_a_database_step(DatabaseStepConnectionsSetting::PerProcess(0));
    assert!(disabled.problems().contains(&refused));
    for enabled in [
        DatabaseStepConnectionsSetting::FromDefinitions,
        DatabaseStepConnectionsSetting::PerProcess(1),
    ] {
        assert!(!with_a_database_step(enabled).problems().contains(&refused));
    }
}

#[test]
fn a_shared_task_with_no_shared_children_is_served_by_the_isolated_children() {
    let mut fixture = Fixture::clean();
    fixture.defs.queues = vec![queue_of("default", 5, None)];
    fixture.worker.shared_async = SharedProcessesSettings::NoProcesses;
    assert!(!fixture
        .problems()
        .contains(&CheckProblemCode::WorkerHasNoSeatForTaskMode));
}

#[test]
fn a_task_on_a_queue_that_the_worker_does_not_serve_needs_no_seat() {
    let mut fixture = Fixture::clean();
    fixture.worker.isolated = IsolatedProcessesSettings::NoProcesses;
    fixture.defs.queues = vec![queue_of("other", 5, None)];
    assert!(!fixture
        .problems()
        .contains(&CheckProblemCode::WorkerHasNoSeatForTaskMode));
}

rule_case!(
    a_slice_and_linger_not_below_the_limit_is_wake_up_slice_and_linger_not_below_time_limit,
    WakeUpSliceAndLingerNotBelowTimeLimit,
    |f| {
        f.worker.workflows = policy_with_slice(Duration::from_secs(58));
    }
);

rule_case!(
    a_self_stop_not_above_the_beat_is_self_stop_not_above_beat_interval,
    SelfStopNotAboveBeatInterval,
    |f| {
        f.worker.beat_interval = Duration::from_secs(120);
    }
);

rule_case!(
    a_prefetch_buffer_with_a_cluster_cap_is_cluster_cap_with_prefetch,
    ClusterCapWithPrefetch,
    |f| {
        f.worker.prefetch_buffer = 5;
        f.defs.cluster_settings.cluster_cap = Some(ClusterCapDeclaration {
            limit: 10,
            stripes: None,
        });
    }
);

rule_case!(
    a_queue_declared_twice_is_queue_name_repeated,
    QueueNameRepeated,
    |f| {
        let queue = queue_of("q", 5, None);
        f.defs.queues = vec![queue.clone(), queue];
    }
);

rule_case!(
    a_worker_setting_outside_its_bound_is_value_out_of_bound,
    ValueOutOfBound,
    |f| {
        f.worker.isolated = IsolatedProcessesSettings::Processes {
            count: 0,
            recycle: RecycleSettings::NO_RECYCLE,
        };
    }
);

// --- sibling codes of the causes that one code held ---

fn value_reader(dependencies: Vec<GraphEdge>) -> GraphNodeSpec {
    let mut reader = GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.a"), dependencies);
    if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
        &mut reader.kind
    {
        spec.input_bindings = vec![NodeInputBinding::NodeValue {
            field: "x".to_owned(),
            source_step_seq: 1,
        }];
    }
    reader
}

rule_case!(
    a_value_of_a_dependency_that_waits_for_does_not_require_is_node_value_not_required_by_waits_for,
    NodeValueNotRequiredByWaitsFor,
    |f| {
        let reader = value_reader(vec![GraphEdge::ended(1)]);
        set_blueprint(
            &mut f,
            bp(
                vec![node(1, "a", vec![]), reader],
                GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
            ),
        );
    }
);

#[test]
fn a_value_of_a_node_that_is_no_dependency_is_not_the_waits_for_code() {
    let mut fixture = Fixture::clean();
    set_blueprint(
        &mut fixture,
        bp(vec![node(1, "a", vec![]), value_reader(vec![])], both_end()),
    );
    let found = fixture.problems();
    assert!(found.contains(&CheckProblemCode::NodeInputNotADependency));
    assert!(!found.contains(&CheckProblemCode::NodeValueNotRequiredByWaitsFor));
}

rule_case!(
    a_node_after_the_end_of_a_node_that_must_complete_is_ended_node_required_by_end_join,
    EndedNodeRequiredByEndJoin,
    |f| {
        set_blueprint(
            &mut f,
            bp(
                vec![
                    node(1, "work", vec![]),
                    node(2, "cleanup", vec![GraphEdge::ended(1)]),
                ],
                both_end(),
            ),
        );
    }
);

#[test]
fn a_node_after_the_end_of_a_node_that_may_fail_has_no_problem() {
    let found = blueprint_problems_of(bp(
        vec![
            node(1, "work", vec![]),
            node(2, "cleanup", vec![GraphEdge::ended(1)]),
        ],
        GraphEndRule::all_of(Some(2), vec![GraphEdge::ended(1), GraphEdge::succeeded(2)]),
    ));
    assert_eq!(found, Vec::new());
}

rule_case!(
    a_quorum_of_zero_is_quorum_not_above_zero,
    QuorumNotAboveZero,
    |f| {
        set_blueprint(
            &mut f,
            bp(
                vec![node(1, "a", vec![])],
                GraphEndRule::quorum_of(Some(1), 0, vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

#[test]
fn a_quorum_of_zero_is_not_the_above_dependency_count_code() {
    let mut fixture = Fixture::clean();
    set_blueprint(
        &mut fixture,
        bp(
            vec![node(1, "a", vec![])],
            GraphEndRule::quorum_of(Some(1), 0, vec![GraphEdge::succeeded(1)]),
        ),
    );
    assert!(!fixture
        .problems()
        .contains(&CheckProblemCode::QuorumAboveDependencyCount));
}

// --- graph blueprints that a builder makes: each cause has its own code ---

/// The check problems of the clean fixture with `blueprint`.
fn blueprint_problems_of(blueprint: GraphBlueprint) -> Vec<CheckProblemCode> {
    let mut fixture = Fixture::clean();
    set_blueprint(&mut fixture, blueprint);
    fixture.problems()
}

fn one_second_sleep(seq: i32, id: &str, dependencies: Vec<GraphEdge>) -> GraphNodeSpec {
    GraphNodeSpec::sleep(
        seq,
        id,
        GraphTimerTarget::after_duration(Duration::from_secs(1)),
        dependencies,
    )
}

#[test]
fn an_end_join_without_members_is_graph_join_without_members() {
    let found = blueprint_problems_of(bp(
        vec![node(1, "a", vec![])],
        GraphEndRule::all_of(None, vec![]),
    ));
    assert_eq!(found, vec![CheckProblemCode::GraphJoinWithoutMembers]);
}

#[test]
fn a_join_node_without_members_is_graph_join_without_members() {
    let empty_join = GraphNodeSpec::join(
        2,
        "j",
        perennial_core_store::workflow_engine::graph_runtime::GraphJoinRule::AllOf,
        vec![],
    );
    let found = blueprint_problems_of(bp(vec![node(1, "a", vec![]), empty_join], both_end()));
    assert_eq!(found, vec![CheckProblemCode::GraphJoinWithoutMembers]);
}

#[test]
fn a_dependency_named_twice_is_graph_join_member_repeated() {
    let twice = node(
        2,
        "b",
        vec![GraphEdge::succeeded(1), GraphEdge::succeeded(1)],
    );
    let found = blueprint_problems_of(bp(
        vec![node(1, "a", vec![]), twice],
        GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    ));
    assert_eq!(found, vec![CheckProblemCode::GraphJoinMemberRepeated]);
}

#[test]
fn an_end_join_member_named_twice_is_graph_join_member_repeated() {
    let found = blueprint_problems_of(bp(
        vec![node(1, "a", vec![])],
        GraphEndRule::all_of(
            Some(1),
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(1)],
        ),
    ));
    assert_eq!(found, vec![CheckProblemCode::GraphJoinMemberRepeated]);
}

#[test]
fn an_output_node_without_a_value_is_output_node_has_no_value() {
    let found = blueprint_problems_of(bp(
        vec![node(1, "a", vec![]), one_second_sleep(2, "s", vec![])],
        GraphEndRule::all_of(
            Some(2),
            vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
        ),
    ));
    assert_eq!(found, vec![CheckProblemCode::OutputNodeHasNoValue]);
}

#[test]
fn a_value_of_a_node_without_a_value_is_node_value_of_node_without_value() {
    let found = blueprint_problems_of(bp(
        vec![
            one_second_sleep(1, "s", vec![]),
            value_reader(vec![GraphEdge::succeeded(1)]),
        ],
        GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    ));
    assert_eq!(found, vec![CheckProblemCode::NodeValueOfNodeWithoutValue]);
}

#[test]
fn a_step_number_that_is_no_node_of_the_graph_is_a_defect_of_the_client() {
    let not_found = [
        GraphValidationProblem::DependencyNotFound {
            step_seq: 1,
            dep_step_seq: 9,
        },
        GraphValidationProblem::EndJoinMemberNotFound { member_step_seq: 9 },
        GraphValidationProblem::OutputNodeNotFound { output_step_seq: 9 },
        GraphValidationProblem::BindingSourceNotFound {
            step_seq: 1,
            field: "x".to_owned(),
            source_step_seq: 9,
        },
    ];
    for problem in &not_found {
        assert_eq!(
            crate::check::rules::route_of(problem),
            crate::check::rules::BlueprintProblemRoute::ClientDefect,
            "{problem:?}"
        );
    }
}

#[test]
fn a_binding_of_a_step_number_that_is_no_node_is_binding_source_not_found() {
    let mut reader = value_reader(vec![GraphEdge::succeeded(1)]);
    if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
        &mut reader.kind
    {
        spec.input_bindings = vec![NodeInputBinding::NodeValue {
            field: "x".to_owned(),
            source_step_seq: 9,
        }];
    }
    let problems =
        perennial_core_store::workflow_engine::graph_runtime::validate_graph_blueprint(&bp(
            vec![node(1, "a", vec![]), reader],
            GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        ))
        .expect_err("a binding of step 9 is refused");
    assert_eq!(
        problems,
        vec![GraphValidationProblem::BindingSourceNotFound {
            step_seq: 2,
            field: "x".to_owned(),
            source_step_seq: 9,
        }]
    );
}

rule_case!(
    a_session_url_that_is_the_database_url_is_pooler_session_url_equals_database_url,
    PoolerSessionUrlEqualsDatabaseUrl,
    |f| {
        f.session_url = Some(f.database_url.clone());
    }
);

rule_case!(
    a_run_deadline_with_nanoseconds_is_duration_not_whole_microseconds,
    DurationNotWholeMicroseconds,
    |f| {
        f.defs.workflow_versions[0].run_deadline =
            WorkflowRunDeadline::AfterDue(Duration::new(3_600, 1));
    }
);

// --- the end hooks of a node ---

fn set_node_hooks(f: &mut Fixture, hooks: Vec<HookTargetSpec>) {
    let mut only = GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]);
    if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
        &mut only.kind
    {
        spec.end_hooks = hooks;
    }
    set_blueprint(
        f,
        bp(
            vec![only],
            GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        ),
    );
}

rule_case!(
    nine_end_hooks_of_a_node_are_end_hook_count_above_maximum,
    EndHookCountAboveMaximum,
    |f| {
        set_node_hooks(&mut f, (0..9).map(|_| hook("t.b")).collect());
    }
);

rule_case!(
    an_end_hook_deadline_of_a_node_with_nanoseconds_is_duration_not_whole_microseconds,
    DurationNotWholeMicroseconds,
    |f| {
        let late = HookTargetSpec::Task {
            task_name: "t.b".to_owned(),
            deadline: EndHookDeadline::AfterEnd(Duration::new(10, 1)),
        };
        set_node_hooks(&mut f, vec![late]);
    }
);

rule_case!(
    an_end_hook_deadline_of_a_node_of_zero_is_duration_not_above_zero,
    DurationNotAboveZero,
    |f| {
        let zero = HookTargetSpec::Task {
            task_name: "t.b".to_owned(),
            deadline: EndHookDeadline::AfterEnd(Duration::ZERO),
        };
        set_node_hooks(&mut f, vec![zero]);
    }
);

/// The graph of one task node whose first attempt starts within `duration`.
fn set_node_deadline(f: &mut Fixture, duration: Duration) {
    let mut only = GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]);
    if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
        &mut only.kind
    {
        spec.deadline = Some(
            perennial_core_store::history::enqueue::TaskSendDeadline::AfterDue {
                duration,
                scope: perennial_core_model::core::task::DeadlineScope::BeforeFirstAttempt,
            },
        );
    }
    set_blueprint(
        f,
        bp(
            vec![only],
            GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        ),
    );
}

rule_case!(
    a_node_deadline_of_zero_is_duration_not_above_zero,
    DurationNotAboveZero,
    |f| {
        set_node_deadline(&mut f, Duration::ZERO);
    }
);

rule_case!(
    a_node_deadline_past_the_time_range_is_value_out_of_bound,
    ValueOutOfBound,
    |f| {
        set_node_deadline(&mut f, Duration::MAX);
    }
);

rule_case!(
    an_end_hook_of_a_node_on_an_unlisted_task_is_definition_referenced_not_listed,
    DefinitionReferencedNotListed,
    |f| {
        set_node_hooks(&mut f, vec![hook("t.gone")]);
    }
);

rule_case!(
    an_end_hook_of_a_node_on_a_keyed_task_is_run_limit_key_on_end_hook_target,
    RunLimitKeyOnEndHookTarget,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::InputField)];
        f.defs.tasks[1].set_run_limit(bind("lim", RunLimitScope::InputField));
        set_node_hooks(&mut f, vec![hook("t.b")]);
    }
);

// --- a graph that starts itself ---

/// The stored form of a plain JSON input: the plain codec header and the text.
fn plain_json(text: &str) -> Vec<u8> {
    let mut stored = vec![perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN];
    stored.extend_from_slice(text.as_bytes());
    stored
}

fn self_starting_child(check_input: &[u8], dependencies: Vec<GraphEdge>) -> Fixture {
    let mut fixture = Fixture::clean();
    fixture.defs.workflow_versions[0]
        .step_definitions
        .push(WaitTarget::Workflow("wf.g".to_owned()));
    let mut spec =
        perennial_core_store::workflow_engine::graph_runtime::GraphChildNodeSpec::new("wf.g");
    spec.version = Some(1);
    spec.static_input = Some(check_input.to_vec());
    let child = GraphNodeSpec::child(1, "again", spec, dependencies);
    set_blueprint(
        &mut fixture,
        bp(
            vec![child],
            GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        ),
    );
    fixture.blueprints[0].check_input = check_input.to_vec();
    fixture
}

#[test]
fn a_graph_that_starts_itself_with_its_input_and_waits_for_nothing_is_graph_nests_itself_without_waits_for(
) {
    let found = self_starting_child(&plain_json("{\"n\":1}"), vec![]).problems();
    assert!(found.contains(&CheckProblemCode::GraphNestsItselfWithoutWaitsFor));
}

#[test]
fn a_graph_that_starts_itself_after_a_node_is_not_reported() {
    let mut fixture = self_starting_child(&plain_json("{\"n\":1}"), vec![]);
    let first = node(1, "first", vec![]);
    let mut spec =
        perennial_core_store::workflow_engine::graph_runtime::GraphChildNodeSpec::new("wf.g");
    spec.version = Some(1);
    spec.static_input = Some(plain_json("{\"n\":1}"));
    let child = GraphNodeSpec::child(2, "again", spec, vec![GraphEdge::succeeded(1)]);
    set_blueprint(
        &mut fixture,
        bp(
            vec![first, child],
            GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2)]),
        ),
    );
    assert!(!fixture
        .problems()
        .contains(&CheckProblemCode::GraphNestsItselfWithoutWaitsFor));
}

#[test]
fn a_graph_that_starts_itself_with_another_input_is_not_reported() {
    let mut fixture = self_starting_child(&plain_json("{\"n\":1}"), vec![]);
    fixture.blueprints[0].check_input = plain_json("{\"n\":2}");
    assert!(!fixture
        .problems()
        .contains(&CheckProblemCode::GraphNestsItselfWithoutWaitsFor));
}

#[test]
fn a_graph_that_starts_another_graph_is_not_reported() {
    let mut fixture = self_starting_child(&plain_json("{\"n\":1}"), vec![]);
    fixture.defs.workflow_versions[0]
        .step_definitions
        .push(WaitTarget::Workflow("wf.d".to_owned()));
    let BuilderAnswer::Graph(graph) = &mut fixture.blueprints[0].answer else {
        panic!("the fixture holds a graph");
    };
    if let perennial_core_store::workflow_engine::graph_runtime::GraphNodeKind::ChildWorkflow(
        spec,
    ) = &mut graph.nodes[0].kind
    {
        spec.workflow_name = "wf.d".to_owned();
    }
    assert!(!fixture
        .problems()
        .contains(&CheckProblemCode::GraphNestsItselfWithoutWaitsFor));
}

// --- the scan of a durable body ---

fn scanned(target: WaitTarget) -> ScannedCall {
    ScannedCall::new(target, DefinitionSite::NotCaptured)
}

fn scan_of(fixture: &mut Fixture) -> &mut DurableBodyScan {
    fixture.body_scans.push(DurableBodyScan {
        workflow_name: "wf.d".to_owned(),
        version: 1.into(),
        body_kind: BodyKind::Async,
        step_calls: vec![scanned(WaitTarget::Task("t.a".to_owned()))],
        observed_calls: Vec::new(),
        sent_calls: Vec::new(),
        inline_step_tasks: Vec::new(),
    });
    fixture.body_scans.last_mut().expect("the scan just pushed")
}

#[test]
fn a_scan_of_the_calls_that_the_version_lists_has_no_problem() {
    let mut fixture = Fixture::clean();
    scan_of(&mut fixture).inline_step_tasks = vec![scanned(WaitTarget::Task("t.a".to_owned()))];
    assert_eq!(fixture.problems(), Vec::new());
}

rule_case!(
    a_step_call_that_the_version_does_not_list_is_step_call_not_in_definitions,
    StepCallNotInDefinitions,
    |f| {
        scan_of(&mut f).step_calls = vec![scanned(WaitTarget::Task("t.b".to_owned()))];
    }
);

rule_case!(
    an_observed_run_that_the_version_does_not_list_is_observed_run_not_in_definitions,
    ObservedRunNotInDefinitions,
    |f| {
        scan_of(&mut f).observed_calls = vec![scanned(WaitTarget::Workflow("wf.g".to_owned()))];
    }
);

rule_case!(
    a_sent_run_that_the_version_does_not_list_is_sent_run_not_in_definitions,
    SentRunNotInDefinitions,
    |f| {
        scan_of(&mut f).sent_calls = vec![scanned(WaitTarget::Task("t.a".to_owned()))];
    }
);

rule_case!(
    a_scan_of_a_version_that_the_definitions_do_not_list_is_definition_referenced_not_listed,
    DefinitionReferencedNotListed,
    |f| {
        scan_of(&mut f).version = 9.into();
    }
);

rule_case!(
    a_blocking_durable_body_of_a_shared_async_version_is_execution_mode_body_kind_mismatch,
    ExecutionModeBodyKindMismatch,
    |f| {
        scan_of(&mut f).body_kind = BodyKind::Blocking;
    }
);

rule_case!(
    an_inline_step_of_a_task_that_the_seat_cannot_run_is_inline_step_isolation_refused,
    InlineStepIsolationRefused,
    |f| {
        scan_of(&mut f).inline_step_tasks = vec![scanned(WaitTarget::Task("t.b".to_owned()))];
    }
);

rule_case!(
    an_inline_step_of_a_limited_task_is_inline_step_of_limited_task,
    InlineStepOfLimitedTask,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::WholeLimit)];
        f.defs.tasks[0].set_run_limit(bind("lim", RunLimitScope::WholeLimit));
        scan_of(&mut f).inline_step_tasks = vec![scanned(WaitTarget::Task("t.a".to_owned()))];
    }
);

rule_case!(
    an_inline_step_of_a_task_that_publishes_is_inline_step_task_publishes_value,
    InlineStepTaskPublishesValue,
    |f| {
        f.defs.tasks[0].published_value_names = vec!["out".to_owned()];
        scan_of(&mut f).inline_step_tasks = vec![scanned(WaitTarget::Task("t.a".to_owned()))];
    }
);

rule_case!(
    an_inline_step_with_a_timeout_not_below_the_wake_up_limit_is_inline_step_timeout_not_below_wake_up_time_limit,
    InlineStepTimeoutNotBelowWakeUpTimeLimit,
    |f| {
        f.task_facts = vec![TaskFacts {
            task_name: "t.a".to_owned(),
            timeout: Duration::from_secs(3_600),
            declared_error_codes: Vec::new(),
            retry: DeclaredTaskRetry::NoRetry,
        }];
        scan_of(&mut f).inline_step_tasks =
            vec![scanned(WaitTarget::Task("t.a".to_owned()))];
    }
);

// --- the rules of the config that a process without a worker or a scheduler keeps ---

#[test]
fn a_slice_and_linger_not_below_the_limit_is_reported_with_no_workflow_in_the_definitions() {
    let mut fixture = Fixture::clean();
    fixture.defs.workflow_versions.clear();
    fixture.defs.workflows.clear();
    fixture.blueprints.clear();
    fixture.worker.workflows = policy_with_slice(Duration::from_secs(58));
    assert!(fixture
        .problems()
        .contains(&CheckProblemCode::WakeUpSliceAndLingerNotBelowTimeLimit));
}

#[test]
fn the_largest_storable_value_is_no_problem_and_bounds_a_schedule_input_by_the_ceiling() {
    let mut fixture = Fixture::clean();
    fixture.defs.cluster_settings.stored_value_limit =
        perennial_core_model::core::declarations::StoredValueLimitDeclaration::LargestStorable;
    // An input that the default limit of 8 MiB refuses.
    let above_the_default = vec![0; 8 * 1024 * 1024 + 1];
    fixture.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![schedule("s", above_the_default)],
    );
    let found = fixture.problems();
    assert!(!found.contains(&CheckProblemCode::ValueOutOfBound));
    assert!(!found.contains(&CheckProblemCode::ScheduleInputTooLarge));
}

/// The stored form of an input has a header byte before the plain bytes.
#[test]
fn a_schedule_input_is_judged_by_its_stored_form_at_the_limit_and_one_byte_over() {
    let limit = 1_024;
    for (plain_bytes, refused) in [(limit - 1, false), (limit, true)] {
        let mut fixture = Fixture::clean();
        fixture.defs.cluster_settings.stored_value_limit =
            perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                1_024,
            );
        fixture.defs.code_schedules =
            perennial_core_model::core::declarations::CodeSchedules::test_set(vec![schedule(
                "s",
                vec![0; plain_bytes],
            )]);
        let found = fixture.problems();
        assert_eq!(
            found.contains(&CheckProblemCode::ScheduleInputTooLarge),
            refused,
            "{plain_bytes} plain bytes"
        );
    }
}

#[test]
fn a_stored_value_limit_outside_its_bound_makes_no_size_problem() {
    let mut fixture = Fixture::clean();
    fixture.defs.cluster_settings.stored_value_limit =
        perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(1);
    fixture.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![schedule("s", vec![0; 2_000])],
    );
    let found = fixture.problems();
    assert!(found.contains(&CheckProblemCode::ValueOutOfBound));
    assert!(!found.contains(&CheckProblemCode::ScheduleInputTooLarge));
    assert!(!found.contains(&CheckProblemCode::NodeInputTooLarge));
}

#[test]
fn a_retry_policy_of_declared_and_retryable_codes_with_every_loss_code_is_clean() {
    let mut codes = vec![
        declared("MY_ERROR"),
        RetryCodeDeclaration::BuiltIn(BuiltInCode::TaskTimeout),
        RetryCodeDeclaration::BuiltIn(BuiltInCode::AttemptCrashedItsChildProcess),
    ];
    codes.extend(
        perennial_core_model::catalog::PROCESS_LOSS_CODES
            .iter()
            .copied()
            .map(RetryCodeDeclaration::BuiltIn),
    );
    let mut fixture = Fixture::clean();
    fixture.task_facts = vec![retry_check("t.a", &["MY_ERROR"], codes)];
    assert_eq!(fixture.problems(), Vec::new());
}

fn refused_builder_text(refused: GraphBlueprintDataRefused) -> GraphValidationProblem {
    GraphValidationProblem::BuilderDataRefused {
        input_index: 0,
        refused,
    }
}

#[test]
fn a_blueprint_text_over_the_bound_is_graph_too_large() {
    let problem = refused_builder_text(GraphBlueprintDataRefused::TextTooLong {
        length: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM + 1,
        maximum: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
    });
    assert_eq!(
        crate::check::rules::route_of(&problem),
        crate::check::rules::BlueprintProblemRoute::Code(CheckProblemCode::GraphTooLarge)
    );
}

#[test]
fn a_builder_whose_data_is_above_the_bound_has_the_one_problem_graph_too_large_at_its_version() {
    let site = source_location("app/flows.py", 12, 1);
    let mut fixture = Fixture::clean();
    fixture.declared_edits.push(Box::new({
        let site = site.clone();
        move |declared| {
            let version = declared
                .workflow_versions
                .iter_mut()
                .find(|version| version.workflow_name == "wf.g")
                .expect("the clean definitions list the graph");
            version.site = DefinitionSite::Captured(site);
        }
    }));
    fixture.blueprints[0].answer = BuilderAnswer::DataTooLong {
        length: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM + 1,
        maximum: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
    };
    let problems = problems_with_location(fixture);
    let [problem] = problems.as_slice() else {
        panic!("one problem, not {problems:?}");
    };
    assert_eq!(problem.code, CheckProblemCode::GraphTooLarge);
    assert_eq!(problem.location, ProblemLocation::at_source(site));
}

#[test]
fn graph_blueprint_data_above_the_bound_is_an_answer_and_a_refused_field_is_an_error() {
    let long = " ".repeat(GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM + 1);
    assert_eq!(
        BuilderAnswer::of_data(&long),
        Ok(BuilderAnswer::DataTooLong {
            length: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM + 1,
            maximum: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
        })
    );
    assert!(matches!(
        BuilderAnswer::of_data("{}"),
        Err(GraphBlueprintDataRefused::FieldRefused { .. })
    ));
}

#[test]
fn a_blueprint_text_with_a_refused_field_is_a_defect_of_the_client() {
    let problem = refused_builder_text(GraphBlueprintDataRefused::FieldRefused {
        field_path: "nodes[0]".to_owned(),
        cause: "missing field".to_owned(),
    });
    assert_eq!(
        crate::check::rules::route_of(&problem),
        crate::check::rules::BlueprintProblemRoute::ClientDefect
    );
}

fn database_step_task(name: &str) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::DatabaseStep,
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: Vec::new(),
    }
}

/// A queue named `name` with `priority` and the cap `permit_limit` (none:
/// no cap). The worker serves every queue of the definitions.
fn queue_of(name: &str, priority: i16, permit_limit: Option<i32>) -> QueueDeclaration {
    QueueDeclaration {
        name: name.to_owned(),
        priority,
        permit_limit,
        stripe_count: None,
    }
}

rule_case!(
    a_worker_that_lists_no_queue_is_worker_serves_no_queue,
    WorkerServesNoQueue,
    |f| {
        f.defs.queues = Vec::new();
    }
);

rule_case!(
    a_served_queue_with_an_empty_name_is_name_invalid,
    NameInvalid,
    |f| {
        f.defs.queues = vec![queue_of("", 5, None)];
    }
);

rule_case!(
    a_served_queue_with_a_name_above_the_bound_is_name_invalid,
    NameInvalid,
    |f| {
        let name = "q".repeat(perennial_core_model::core::defaults::QUEUE_NAME_MAX_BYTES + 1);
        f.defs.queues = vec![queue_of(&name, 5, None)];
    }
);

rule_case!(
    a_served_queue_with_a_cap_of_zero_is_value_out_of_bound,
    ValueOutOfBound,
    |f| {
        f.defs.queues = vec![queue_of("capped", 5, Some(0))];
    }
);

rule_case!(
    a_schedule_priority_outside_one_to_a_hundred_is_value_out_of_bound,
    ValueOutOfBound,
    |f| {
        let mut declared = schedule("s", Vec::new());
        declared.target = ScheduleTargetSpec::Task {
            task_name: "t.b".to_owned(),
            priority: Some(0),
            deadline_after: None,
            retention: RetentionKind::Forever,
        };
        f.defs.code_schedules =
            perennial_core_model::core::declarations::CodeSchedules::test_set(vec![declared]);
        f.scheduler = SchedulerSettings::RunScheduler {
            check_interval: std::time::Duration::from_secs(5),
        };
    }
);

rule_case!(
    a_hook_on_a_database_step_task_is_end_hook_target_not_queued_task,
    EndHookTargetNotQueuedTask,
    |f| {
        f.defs.tasks.push(database_step_task("t.step"));
        f.defs.workflow_versions[0].run_hooks = vec![hook("t.step")];
    }
);

rule_case!(
    a_schedule_on_a_database_step_task_is_schedule_target_not_queued_task,
    ScheduleTargetNotQueuedTask,
    |f| {
        f.defs.tasks.push(database_step_task("t.step"));
        let mut declared = schedule("s", Vec::new());
        declared.target = ScheduleTargetSpec::Task {
            task_name: "t.step".to_owned(),
            priority: None,
            deadline_after: None,
            retention: RetentionKind::Forever,
        };
        f.defs.code_schedules =
            perennial_core_model::core::declarations::CodeSchedules::test_set(vec![declared]);
        f.scheduler = SchedulerSettings::RunScheduler {
            check_interval: std::time::Duration::from_secs(5),
        };
    }
);

rule_case!(
    a_workflow_declared_twice_in_one_form_is_workflow_name_repeated,
    WorkflowNameRepeated,
    |f| {
        let again = f.defs.workflows[0].clone();
        f.defs.workflows.push(again);
    }
);

rule_case!(
    a_workflow_declared_as_a_graph_and_as_a_durable_function_is_workflow_form_mismatch,
    WorkflowFormMismatch,
    |f| {
        let mut other = f.defs.workflows[0].clone();
        other.form = WorkflowForm::DurableFunction;
        f.defs.workflows.push(other);
    }
);

rule_case!(
    a_version_of_another_form_than_its_workflow_is_workflow_form_mismatch,
    WorkflowFormMismatch,
    |f| {
        f.defs.workflow_versions[0].body = test_durable_body();
    }
);

#[test]
fn a_workflow_declared_in_two_forms_is_one_mismatch_and_no_repeated_name() {
    let mut f = Fixture::clean();
    let mut other = f.defs.workflows[0].clone();
    other.form = WorkflowForm::DurableFunction;
    f.defs.workflows.push(other);
    let found = f.problems();
    assert!(found.contains(&CheckProblemCode::WorkflowFormMismatch));
    assert!(!found.contains(&CheckProblemCode::WorkflowNameRepeated));
}

fn unreadable_body_problem(
    code: crate::check::ClientCheckCode,
) -> crate::check::ClientCheckProblem {
    crate::check::ClientCheckProblem::new(
        code,
        crate::check::CheckSubject::WorkflowVersion {
            name: "wf.g".to_owned(),
            version: 1.into(),
        },
        "no source",
    )
}

#[test]
fn a_blocking_client_problem_stops_create_and_is_listed_with_its_subject() {
    let mut fixture = Fixture::clean();
    fixture.host_problems = vec![unreadable_body_problem(
        crate::check::ClientCheckCode::DurableBodyReadsClock,
    )];
    let invalid = fixture
        .checked()
        .err()
        .expect("a blocking problem stops create");
    let listed = &invalid.problems.problems()[0];
    assert_eq!(listed.code, CheckProblemCode::DurableBodyReadsClock);
    assert_eq!(listed.subject.as_str(), "workflow wf.g version 1");
}

#[test]
fn a_finding_of_the_host_does_not_stop_create() {
    let mut fixture = Fixture::clean();
    fixture.host_problems = vec![
        unreadable_body_problem(crate::check::ClientCheckCode::BodySourceNotAvailable),
        unreadable_body_problem(crate::check::ClientCheckCode::BodyScanBoundReached),
    ];
    assert_eq!(fixture.problems(), Vec::new());
}

#[test]
fn check_definitions_answers_a_list_of_findings_alone_as_passed_with_the_findings() {
    let narrow = clean_definitions();
    let code = code_of(&narrow);
    let defs = DeclaredDefinitions::widened_for_test(&narrow);
    let findings = [unreadable_body_problem(
        crate::check::ClientCheckCode::BodySourceNotAvailable,
    )];
    let inputs = crate::check::DefinitionInputs {
        family: ClientFamily::Python,
        definitions: &defs,
        code: &code,
        blueprints: &[],
        body_scans: &[],
        record_unions: &[],
        host_problems: &findings,
    };
    let passed = crate::check::check_definitions(&inputs).expect("findings alone pass");
    assert_eq!(passed.findings.len(), 1);
    assert_eq!(
        passed.findings[0].code,
        CheckProblemCode::BodySourceNotAvailable
    );
    assert_eq!(
        passed.findings[0].severity,
        crate::check::CheckSeverity::Finding
    );
}

#[test]
fn check_definitions_lists_a_finding_beside_a_blocking_problem_in_invalid_config() {
    let narrow = clean_definitions();
    let code = code_of(&narrow);
    let defs = DeclaredDefinitions::widened_for_test(&narrow);
    let found = [
        unreadable_body_problem(crate::check::ClientCheckCode::BodySourceNotAvailable),
        unreadable_body_problem(crate::check::ClientCheckCode::DurableBodyReadsClock),
    ];
    let inputs = crate::check::DefinitionInputs {
        family: ClientFamily::Python,
        definitions: &defs,
        code: &code,
        blueprints: &[],
        body_scans: &[],
        record_unions: &[],
        host_problems: &found,
    };
    let invalid =
        crate::check::check_definitions(&inputs).expect_err("a blocking problem fails the check");
    assert_eq!(invalid.problems.problems().len(), 2);
}

#[test]
fn a_discarded_outcome_is_a_finding_and_does_not_stop_create() {
    let problem = crate::check::ClientCheckProblem::new(
        crate::check::ClientCheckCode::OutcomeDiscardedWithoutIgnore,
        crate::check::CheckSubject::Task {
            name: "t.a".to_owned(),
        },
        "line 4",
    );
    let mut fixture = Fixture::clean();
    fixture.host_problems = vec![problem.clone()];
    assert_eq!(fixture.problems(), Vec::new());

    let narrow = clean_definitions();
    let code = code_of(&narrow);
    let defs = DeclaredDefinitions::widened_for_test(&narrow);
    let findings = [problem];
    let inputs = crate::check::DefinitionInputs {
        family: ClientFamily::Python,
        definitions: &defs,
        code: &code,
        blueprints: &[],
        body_scans: &[],
        record_unions: &[],
        host_problems: &findings,
    };
    let passed = crate::check::check_definitions(&inputs).expect("a finding passes");
    assert_eq!(passed.findings.len(), 1);
    assert_eq!(
        passed.findings[0].code,
        CheckProblemCode::OutcomeDiscardedWithoutIgnore
    );
    assert_eq!(
        passed.findings[0].severity,
        crate::check::CheckSeverity::Finding
    );
    assert_eq!(passed.findings[0].subject.as_str(), "task t.a");
}

#[test]
fn a_target_with_no_name_and_an_unread_stop_request_are_findings() {
    use crate::check::{CheckSeverity, CheckSubject, ClientCheckCode, ClientCheckProblem};
    for code in [
        ClientCheckCode::WaitTargetNotNamed,
        ClientCheckCode::StopRequestNotRead,
    ] {
        let subject = CheckSubject::Task {
            name: "t.a".to_owned(),
        };
        let problem = ClientCheckProblem::new(code, subject, "line 4");
        assert_eq!(
            problem.listed().severity,
            CheckSeverity::Finding,
            "{code:?}"
        );
        let mut fixture = Fixture::clean();
        fixture.host_problems = vec![problem];
        assert_eq!(fixture.problems(), Vec::new(), "{code:?}");
    }
}

#[test]
fn the_client_codes_that_block_are_listed_with_their_subject() {
    for code in [
        crate::check::ClientCheckCode::DeclaredErrorIsFinal,
        crate::check::ClientCheckCode::ScheduleOptionNotForTarget,
    ] {
        let mut fixture = Fixture::clean();
        fixture.host_problems = vec![crate::check::ClientCheckProblem::new(
            code,
            crate::check::CheckSubject::Task {
                name: "t.a".to_owned(),
            },
            "found",
        )];
        let invalid = fixture
            .checked()
            .err()
            .expect("a blocking problem stops create");
        let listed = &invalid.problems.problems()[0];
        assert_eq!(listed.code, code.code());
        assert_eq!(listed.subject.as_str(), "task t.a");
        assert_eq!(listed.severity, crate::check::CheckSeverity::Problem);
    }
}

#[test]
fn a_queue_priority_outside_1_to_100_is_value_out_of_bound() {
    let queue = |priority: i16| QueueDeclaration {
        name: "q".to_owned(),
        priority,
        permit_limit: None,
        stripe_count: None,
    };
    let problems_of = |priority: i16| {
        let mut fixture = Fixture::clean();
        fixture.defs.queues = vec![queue(priority)];
        fixture.problems()
    };
    for priority in [i16::MIN, -1, 0, 101, i16::MAX] {
        assert_eq!(
            problems_of(priority),
            vec![CheckProblemCode::ValueOutOfBound],
            "priority {priority}"
        );
    }
    for priority in [1, 50, 100] {
        assert_eq!(problems_of(priority), Vec::new(), "priority {priority}");
    }
}

/// Numbers that no field holds: below every lower bound, outside the signed
/// 64-bit range, and with a fraction.
fn numbers_outside_every_bound() -> Vec<DeclaredNumber> {
    vec![
        DeclaredNumber::Whole(-1),
        DeclaredNumber::Whole(i64::MIN),
        DeclaredNumber::WholeOutside64Bits {
            sign: crate::check::DeclaredSign::Positive,
            text: "18446744073709551616".to_owned(),
        },
        DeclaredNumber::WholeOutside64Bits {
            sign: crate::check::DeclaredSign::Negative,
            text: "-9223372036854775809".to_owned(),
        },
        DeclaredNumber::NotWhole {
            text: "1.5".to_owned(),
        },
    ]
}

/// A change of one declared number of the clean fixture.
type NumberEdit = fn(&mut DeclaredDefinitions, DeclaredNumber);

/// The declared numbers of the definitions, each with the change that sets
/// it in the clean fixture.
fn definition_number_fields() -> Vec<(&'static str, NumberEdit)> {
    vec![
        ("queue priority", |d, n| d.queues[0].priority = n),
        ("queue cap", |d, n| {
            d.queues[0].cap = DeclaredQueueCap::AtMost {
                limit: n,
                stripes: DeclaredStripes::Default,
            };
        }),
        ("queue cap stripes", |d, n| {
            d.queues[0].cap = DeclaredQueueCap::AtMost {
                limit: 3.into(),
                stripes: DeclaredStripes::Count(n),
            };
        }),
        ("wake-up priority", |d, n| {
            d.workflow_versions[1].wake_up_priority = Some(n);
        }),
        ("segment limit", |d, n| {
            d.workflow_versions[1].body = DeclaredVersionBody::DurableFunction {
                segment_limit: n,
                observed_definitions: Vec::new(),
                sent_definitions: Vec::new(),
            };
        }),
        ("signal buffer limit", |d, n| {
            d.workflows[0].signals[0].buffer_limit = n;
        }),
        ("retention days", |d, n| {
            d.retention_classes.push(DeclaredRetentionClass {
                site: DefinitionSite::NotCaptured,
                family: RetentionFamily::Task,
                retention: DeclaredRetention::Days(n),
            });
        }),
        ("stored value limit", |d, n| {
            d.cluster_settings.stored_value_limit =
                perennial_core_model::check_words::declared::DeclaredStoredValueLimit::AtMostBytes(
                    n,
                );
        }),
        ("worker snapshot days", |d, n| {
            d.cluster_settings.worker_snapshot_days = n;
        }),
        ("batches at once", |d, n| {
            d.cluster_settings.batches_at_once = n;
        }),
        ("free lock entries", |d, n| {
            d.cluster_settings.lock_entries_for_other_apps = n;
        }),
        ("cluster cap", |d, n| {
            d.cluster_settings.cluster_cap = DeclaredClusterCap::AtMost {
                limit: n,
                stripes: DeclaredStripes::Default,
            };
        }),
    ]
}

/// The declared numbers of the options of the task `t.a` (shared async),
/// each with the change that sets it.
fn task_option_number_fields() -> Vec<(&'static str, NumberEdit)> {
    vec![
        ("timeout", |d, n| d.tasks[0].timeout_micros = n),
        ("cancel grace", |d, n| {
            if let DeclaredTaskPlacement::Queued { cancel_grace, .. } = &mut d.tasks[0].placement {
                *cancel_grace = DeclaredCancelGrace::Microseconds(n);
            }
        }),
        ("retry attempts", |d, n| {
            d.tasks[0].retry = retry_on(retryable_codes(), n);
        }),
        ("retry jitter", |d, n| {
            d.tasks[0].retry = DeclaredTaskRetry::RetryOn {
                codes: retryable_codes(),
                max_attempts: 3.into(),
                jitter_percent: n,
                backoff: DeclaredBackoff::Fixed {
                    intervals_micros: vec![60_000_000.into()],
                },
            };
        }),
        ("retry interval", |d, n| {
            d.tasks[0].retry = DeclaredTaskRetry::RetryOn {
                codes: retryable_codes(),
                max_attempts: 3.into(),
                jitter_percent: 0.into(),
                backoff: DeclaredBackoff::Fixed {
                    intervals_micros: vec![n],
                },
            };
        }),
        ("retry base", |d, n| {
            d.tasks[0].retry = exponential_retry(n, DeclaredMaxDelayMicros::NoCap);
        }),
        ("retry cap", |d, n| {
            let cap = DeclaredMaxDelayMicros::AtMost(n);
            d.tasks[0].retry = exponential_retry(1_000_000.into(), cap);
        }),
    ]
}

/// An exponential retry policy of 3 attempts on [`retryable_codes`].
fn exponential_retry(
    base_micros: DeclaredNumber,
    max_delay: DeclaredMaxDelayMicros,
) -> DeclaredTaskRetry {
    DeclaredTaskRetry::RetryOn {
        codes: retryable_codes(),
        max_attempts: 3.into(),
        jitter_percent: 0.into(),
        backoff: DeclaredBackoff::Exponential {
            base_micros,
            max_delay,
        },
    }
}

/// The change of the task option `label` of [`task_option_number_fields`].
fn task_option_edit(label: &str) -> NumberEdit {
    match task_option_number_fields()
        .into_iter()
        .find(|(name, _)| *name == label)
    {
        Some((_, edit)) => edit,
        None => panic!("the task option fields name `{label}`"),
    }
}

/// A retry code that every task may name: a built-in code that a policy
/// retries.
fn retryable_codes() -> Vec<RetryCodeDeclaration> {
    vec![RetryCodeDeclaration::BuiltIn(
        BuiltInCode::UnhandledException,
    )]
}

/// The unit of a field of [`definition_number_fields`] and
/// [`task_option_number_fields`] that holds a duration; none for a count.
fn duration_unit_of(label: &str) -> Option<&'static str> {
    match label {
        "retention days" | "worker snapshot days" => Some("days"),
        "timeout" | "cancel grace" | "retry interval" | "retry base" | "retry cap" => {
            Some("microseconds")
        }
        _ => None,
    }
}

/// The code of the spec for `number` in a field of `unit` (none for a
/// count): a duration not above zero is `DURATION_NOT_ABOVE_ZERO`, a
/// duration with a fraction of its unit is `DURATION_NOT_WHOLE_*`, and every
/// other number outside its bound is `VALUE_OUT_OF_BOUND`.
fn expected_code_of(number: &DeclaredNumber, unit: Option<&str>) -> CheckProblemCode {
    let negative = number.to_string().starts_with('-');
    match (unit, number, negative) {
        (None, _, _) => CheckProblemCode::ValueOutOfBound,
        (Some(_), _, true) => CheckProblemCode::DurationNotAboveZero,
        (Some("days"), DeclaredNumber::NotWhole { .. }, false) => {
            CheckProblemCode::DurationNotWholeDays
        }
        (Some(_), DeclaredNumber::NotWhole { .. }, false) => {
            CheckProblemCode::DurationNotWholeMicroseconds
        }
        (Some(_), DeclaredNumber::Whole(_) | DeclaredNumber::WholeOutside64Bits { .. }, false) => {
            CheckProblemCode::ValueOutOfBound
        }
    }
}

/// A declared number outside the width of its narrow field (beyond 16, 32 or
/// 64 bits, or with a fraction) reaches the check, which refuses it with one
/// problem: `VALUE_OUT_OF_BOUND` for a count, and for a duration the code of
/// its cause (not above zero, not whole units, outside the bound). The
/// bridges read every number wide and the parse of the check owns each
/// bound.
#[test]
fn every_declared_number_outside_its_bound_is_one_problem_of_its_cause() {
    let fields = definition_number_fields()
        .into_iter()
        .chain(task_option_number_fields());
    for (label, edit) in fields {
        for number in numbers_outside_every_bound() {
            let expected = expected_code_of(&number, duration_unit_of(label));
            let shown = number.to_string();
            let mut fixture = Fixture::clean();
            fixture
                .declared_edits
                .push(Box::new(move |d| edit(d, number)));
            let checked = fixture.checked();
            let Err(invalid) = checked else {
                panic!("{label} {shown}: the check refuses the number");
            };
            let problems = invalid.problems.problems();
            assert_eq!(problems.len(), 1, "{label} {shown}: {problems:?}");
            assert_eq!(problems[0].code, expected, "{label} {shown}");
            assert!(
                problems[0].detail.as_str().contains(&shown),
                "{label}: the detail names the number as declared: {}",
                problems[0].detail.as_str()
            );
        }
    }
}

/// An option of a task that is a number of its width but outside the bound
/// of its rule is one `VALUE_OUT_OF_BOUND` of the task: the check owns every
/// refusal of the declared options (a bridge never turns a refused
/// declaration into other options).
#[test]
fn a_task_option_outside_its_rule_is_one_value_out_of_bound_of_the_task() {
    let below_one_second = DeclaredNumber::Whole(999_999);
    let cases: Vec<(&str, NumberEdit, DeclaredNumber)> = vec![
        (
            "timeout below 1 s",
            |d, n| d.tasks[0].timeout_micros = n,
            below_one_second.clone(),
        ),
        (
            "timeout above 49.7 days",
            |d, n| d.tasks[0].timeout_micros = n,
            DeclaredNumber::Whole(4_294_967_295_001),
        ),
        (
            "one attempt",
            task_option_edit("retry attempts"),
            DeclaredNumber::Whole(1),
        ),
        (
            "jitter above 100",
            task_option_edit("retry jitter"),
            DeclaredNumber::Whole(101),
        ),
        (
            "interval below 1 s",
            task_option_edit("retry interval"),
            below_one_second.clone(),
        ),
        (
            "base below 1 s",
            task_option_edit("retry base"),
            below_one_second,
        ),
    ];
    for (label, edit, number) in cases {
        let mut fixture = Fixture::clean();
        fixture
            .declared_edits
            .push(Box::new(move |d| edit(d, number)));
        let Err(invalid) = fixture.checked() else {
            panic!("{label}: the check refuses the option");
        };
        let problems = invalid.problems.problems();
        assert_eq!(problems.len(), 1, "{label}: {problems:?}");
        assert_eq!(
            problems[0].code,
            CheckProblemCode::ValueOutOfBound,
            "{label}"
        );
        assert_eq!(problems[0].subject.as_str(), "task t.a", "{label}");
    }
}

/// A duration option of a task that is zero is one `DURATION_NOT_ABOVE_ZERO`
/// of the task (the spec's code for a duration not above zero, the same as
/// for the durations of the run limits, deadlines and hooks); a fraction of a
/// microsecond is one `DURATION_NOT_WHOLE_MICROSECONDS`.
#[test]
fn a_task_duration_of_zero_or_a_fraction_is_one_problem_of_its_cause() {
    let labels = [
        "timeout",
        "cancel grace",
        "retry interval",
        "retry base",
        "retry cap",
    ];
    let cases = [
        (
            DeclaredNumber::Whole(0),
            CheckProblemCode::DurationNotAboveZero,
        ),
        (
            DeclaredNumber::NotWhole {
                text: "1000000.5".to_owned(),
            },
            CheckProblemCode::DurationNotWholeMicroseconds,
        ),
    ];
    for label in labels {
        for (number, expected) in cases.clone() {
            let edit = task_option_edit(label);
            let mut fixture = Fixture::clean();
            fixture
                .declared_edits
                .push(Box::new(move |d| edit(d, number)));
            let Err(invalid) = fixture.checked() else {
                panic!("{label}: the check refuses the duration");
            };
            let problems = invalid.problems.problems();
            assert_eq!(problems.len(), 1, "{label}: {problems:?}");
            assert_eq!(problems[0].code, expected, "{label}");
            assert_eq!(problems[0].subject.as_str(), "task t.a", "{label}");
        }
    }
}

/// The check builds the stored options of a task from its declaration: the
/// stored options are those that the options constructor makes of the
/// declared values.
#[test]
fn the_check_builds_the_stored_options_of_the_declared_task() {
    use perennial_core_model::core::task::declared_options::{
        DeclaredMicroseconds, DeclaredRetry, DeclaredTaskOptions, RetryCodeScope,
    };
    let mut fixture = Fixture::clean();
    fixture.declared_edits.push(Box::new(|d| {
        d.tasks[0].timeout_micros = 45_000_000.into();
        d.tasks[0].retry = retry_on(retryable_codes(), 4.into());
    }));
    let checked = fixture.checked().expect("the declaration passes the check");
    let expected = TaskOptionsSpec::of_declared(DeclaredTaskOptions {
        task_name: "t.a".to_owned(),
        queue: "default".to_owned(),
        execution: ExecutionMode::SharedAsync,
        timeout_micros: DeclaredMicroseconds::Set(45_000_000),
        cancel_grace_micros: DeclaredMicroseconds::NotSet,
        retry: DeclaredRetry::Fixed {
            intervals: vec![Duration::from_secs(60)],
            max_attempts: 4,
            jitter_percent: 0,
            retry_for: vec!["UNHANDLED_EXCEPTION".to_owned()],
        },
        retry_codes: RetryCodeScope::Declared(Vec::new()),
        output_limit: perennial_core_model::core::task::TaskOutputLimit::NotDeclared,
    })
    .expect("the expected options build");
    let stored = &checked.definitions().tasks[0].options;
    assert_eq!(stored, &expected);
}

/// An isolated task left to its body stores no cancel grace, whatever grace
/// it declared: the stored grace is also the choice to kill the child after
/// it. An isolated task that is killed after its grace stores the grace.
#[test]
fn an_isolated_task_left_to_its_body_stores_no_cancel_grace() {
    use perennial_core_model::check_words::declared::DeclaredOnStopRequest;
    use perennial_core_model::core::task::declared_options::{
        DeclaredMicroseconds, DeclaredRetry, DeclaredTaskOptions, RetryCodeScope,
    };
    let stored_grace_of = |on_stop: DeclaredOnStopRequest| -> DeclaredMicroseconds {
        let mut fixture = Fixture::clean();
        fixture.defs.tasks[0] = task("t.a", ExecutionMode::Isolated);
        fixture.declared_edits.push(Box::new(move |d| {
            if let DeclaredTaskPlacement::Queued {
                execution_mode,
                cancel_grace,
                on_stop_request,
                ..
            } = &mut d.tasks[0].placement
            {
                *execution_mode = ExecutionMode::Isolated;
                *cancel_grace = DeclaredCancelGrace::Microseconds(1_000_000.into());
                *on_stop_request = on_stop;
            }
        }));
        let checked = fixture.checked().expect("the declaration passes the check");
        let stored = &checked.definitions().tasks[0].options;
        let with_grace = |grace: DeclaredMicroseconds| {
            TaskOptionsSpec::of_declared(DeclaredTaskOptions {
                task_name: "t.a".to_owned(),
                queue: "default".to_owned(),
                execution: ExecutionMode::Isolated,
                timeout_micros: DeclaredMicroseconds::Set(30_000_000),
                cancel_grace_micros: grace,
                retry: DeclaredRetry::NoRetry,
                retry_codes: RetryCodeScope::Declared(Vec::new()),
                output_limit: perennial_core_model::core::task::TaskOutputLimit::NotDeclared,
            })
            .expect("the expected options build")
        };
        match stored == &with_grace(DeclaredMicroseconds::NotSet) {
            true => DeclaredMicroseconds::NotSet,
            false => {
                assert_eq!(stored, &with_grace(DeclaredMicroseconds::Set(1_000_000)));
                DeclaredMicroseconds::Set(1_000_000)
            }
        }
    };
    assert_eq!(
        stored_grace_of(DeclaredOnStopRequest::LeaveToBody),
        DeclaredMicroseconds::NotSet
    );
    assert_eq!(
        stored_grace_of(DeclaredOnStopRequest::KillAfterGrace),
        DeclaredMicroseconds::Set(1_000_000)
    );
}

/// Only an isolated task has the choice of its stop request: a shared task that
/// names one of the two is a problem, and a task that names none is not.
#[test]
fn a_stop_request_choice_on_a_shared_task_is_a_problem() {
    use perennial_core_model::check_words::declared::DeclaredOnStopRequest;
    let problems_of = |mode: ExecutionMode, on_stop: DeclaredOnStopRequest| {
        let mut fixture = Fixture::clean();
        fixture.defs.tasks[0] = task("t.a", mode);
        fixture.declared_edits.push(Box::new(move |declared| {
            if let DeclaredTaskPlacement::Queued {
                on_stop_request, ..
            } = &mut declared.tasks[0].placement
            {
                *on_stop_request = on_stop;
            }
        }));
        codes_of(fixture)
    };
    let choices = [
        DeclaredOnStopRequest::KillAfterGrace,
        DeclaredOnStopRequest::LeaveToBody,
    ];
    for mode in [ExecutionMode::SharedAsync, ExecutionMode::SharedThread] {
        for choice in choices {
            assert_eq!(
                problems_of(mode, choice),
                vec![CheckProblemCode::OnStopRequestOnSharedTask],
                "{mode:?} {choice:?}"
            );
        }
        assert_eq!(problems_of(mode, DeclaredOnStopRequest::NotSet), Vec::new());
    }
    for choice in choices {
        assert_eq!(problems_of(ExecutionMode::Isolated, choice), Vec::new());
    }
}

/// A durable function whose segment limit is outside its bound is one
/// `VALUE_OUT_OF_BOUND`: a client registers no body under a limit that the
/// code registry cannot hold, and the check does not report the missing body
/// as a second problem.
#[test]
fn a_segment_limit_outside_its_bound_is_one_problem_without_its_body() {
    for limit in [0_i64, 10_001, i64::MAX] {
        let mut fixture = Fixture::clean();
        let mut without_the_durable_body = fixture.defs.clone();
        without_the_durable_body
            .workflow_versions
            .retain(|version| version.workflow_name != "wf.d");
        fixture.code = Some(code_of(&without_the_durable_body));
        fixture.declared_edits.push(Box::new(move |d| {
            d.workflow_versions[1].body = DeclaredVersionBody::DurableFunction {
                segment_limit: limit.into(),
                observed_definitions: Vec::new(),
                sent_definitions: Vec::new(),
            };
        }));
        assert_eq!(
            fixture.problems(),
            vec![CheckProblemCode::ValueOutOfBound],
            "limit {limit}"
        );
    }
}

/// A queue priority outside its bound is one problem, with or without a
/// worker: the worker serves the queues of the definitions and does not
/// report their numbers again.
#[test]
fn a_queue_priority_outside_its_bound_is_one_problem_with_a_worker() {
    let mut fixture = Fixture::clean();
    fixture.defs.queues[0].priority = 0;
    let Err(invalid) = fixture.checked() else {
        panic!("the check refuses the priority");
    };
    let problems = invalid.problems.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(problems[0].code, CheckProblemCode::ValueOutOfBound);
    assert_eq!(problems[0].subject.as_str(), "queue high");
}

/// The worker serves the queues of the definitions, with their priority and
/// their cap.
#[test]
fn the_worker_serves_the_queues_of_the_definitions() {
    use perennial_core_model::worker_manifest::{QueueConcurrency, Queues};
    let checked = Fixture::clean()
        .checked()
        .expect("the clean fixture passes");
    let perennial_core_operations::client_calls::config::CheckedWorker::Worker(manifest) =
        checked.config().worker()
    else {
        panic!("the clean fixture has a worker");
    };
    let Queues::Custom { queues } = &manifest.claim.queues else {
        panic!("the worker serves the queues of the definitions");
    };
    let served: Vec<(String, u32, Option<u32>)> = queues
        .iter()
        .map(|queue| {
            let cap = match queue.max_concurrency {
                QueueConcurrency::NoLimit => None,
                QueueConcurrency::Tasks { tasks } => Some(tasks.0.get()),
            };
            (queue.name.clone(), queue.priority.0.get(), cap)
        })
        .collect();
    assert_eq!(
        served,
        vec![
            ("high".to_owned(), 1, Some(3)),
            ("low".to_owned(), 100, None)
        ]
    );
}

#[test]
fn a_cluster_record_window_outside_1_to_1825_days_is_refused_with_the_code_of_its_cause() {
    let cases = [
        (0_i16, CheckProblemCode::DurationNotAboveZero),
        (-1, CheckProblemCode::DurationNotAboveZero),
        (1_826, CheckProblemCode::ValueOutOfBound),
    ];
    for (days, expected) in cases {
        for field in [
            "worker_snapshot_days",
            "incident_record_days",
            "request_record_days",
        ] {
            let mut fixture = Fixture::clean();
            let settings = &mut fixture.defs.cluster_settings;
            match field {
                "worker_snapshot_days" => settings.worker_snapshot_days = days,
                "incident_record_days" => settings.incident_record_days = days,
                _ => settings.request_record_days = days,
            }
            assert!(fixture.problems().contains(&expected), "{field} {days}");
        }
    }
}

#[test]
fn a_scheduler_check_interval_outside_1_to_60_whole_seconds_is_refused_by_the_check() {
    for interval in [
        std::time::Duration::ZERO,
        std::time::Duration::from_secs(61),
        std::time::Duration::from_millis(1_500),
    ] {
        let mut fixture = Fixture::clean();
        fixture.scheduler = SchedulerSettings::RunScheduler {
            check_interval: interval,
        };
        assert!(!fixture.problems().is_empty(), "{interval:?}");
    }
}

/// The problems of `fixture` as their codes and their subjects: none when
/// the check passes.
fn codes_and_subjects(fixture: Fixture) -> Vec<(CheckProblemCode, String)> {
    match fixture.checked() {
        Ok(_) => Vec::new(),
        Err(invalid) => invalid
            .problems
            .problems()
            .iter()
            .map(|problem| (problem.code, problem.subject.as_str().to_owned()))
            .collect(),
    }
}

/// The problems of a fixture whose config has no worker and a scheduler of
/// `interval`.
fn scheduler_problems_without_worker(
    interval: std::time::Duration,
) -> Vec<(CheckProblemCode, String)> {
    let mut fixture = Fixture::clean();
    fixture.worker_presence = WorkerPresence::Absent;
    fixture.scheduler = SchedulerSettings::RunScheduler {
        check_interval: interval,
    };
    codes_and_subjects(fixture)
}

#[test]
fn a_scheduler_check_interval_outside_1_to_60_whole_seconds_is_refused_with_no_worker() {
    for (interval, code) in [
        (
            std::time::Duration::ZERO,
            CheckProblemCode::DurationNotAboveZero,
        ),
        (
            std::time::Duration::from_secs(61),
            CheckProblemCode::ValueOutOfBound,
        ),
        (
            std::time::Duration::from_millis(1_500),
            CheckProblemCode::DurationNotWholeSeconds,
        ),
    ] {
        assert_eq!(
            scheduler_problems_without_worker(interval),
            vec![(code, "scheduler".to_owned())],
            "{interval:?}"
        );
    }
}

#[test]
fn a_scheduler_check_interval_of_1_and_of_60_seconds_is_accepted_with_no_worker() {
    for seconds in [1, 60] {
        assert_eq!(
            scheduler_problems_without_worker(std::time::Duration::from_secs(seconds)),
            Vec::new(),
            "{seconds} s"
        );
    }
}

#[test]
fn a_scheduler_check_interval_outside_its_bound_has_the_subject_scheduler_with_a_worker() {
    let mut fixture = Fixture::clean();
    fixture.scheduler = SchedulerSettings::RunScheduler {
        check_interval: std::time::Duration::from_secs(61),
    };
    assert_eq!(
        codes_and_subjects(fixture),
        vec![(CheckProblemCode::ValueOutOfBound, "scheduler".to_owned())]
    );
}

// --- one cause, one problem; every problem reported (independent review of the check) ---

/// The codes of the problems of `fixture`, in the order of the check.
fn codes_of(fixture: Fixture) -> Vec<CheckProblemCode> {
    fixture.problems()
}

/// A fixture with one schedule `s` of the task `t.b` and a scheduler.
fn with_one_schedule() -> Fixture {
    let mut fixture = Fixture::clean();
    fixture.defs.code_schedules = perennial_core_model::core::declarations::CodeSchedules::test_set(
        vec![schedule("s", Vec::new())],
    );
    fixture.scheduler = SchedulerSettings::RunScheduler {
        check_interval: Duration::from_secs(5),
    };
    fixture
}

/// A time zone of no bytes or above 64 bytes is not an IANA name: one
/// `TIME_ZONE_UNKNOWN`, not a `NAME_INVALID` beside it.
#[test]
fn a_time_zone_outside_1_to_64_bytes_is_one_time_zone_unknown() {
    for time_zone in [String::new(), "A".repeat(65)] {
        let mut fixture = with_one_schedule();
        fixture.defs.code_schedules.listed_mut()[0].time_zone = time_zone.clone();
        assert_eq!(
            codes_of(fixture),
            vec![CheckProblemCode::TimeZoneUnknown],
            "time zone of {} bytes",
            time_zone.len()
        );
    }
}

/// A fixed retry policy whose waits are neither 1 nor one for each retry is
/// one `RETRY_WAIT_COUNT_MISMATCH`: a shape of the policy, no number out of
/// its bound.
#[test]
fn a_fixed_policy_with_a_wrong_count_of_waits_is_one_retry_wait_count_mismatch() {
    for waits in [0_usize, 2, 4] {
        let mut fixture = Fixture::clean();
        fixture.declared_edits.push(Box::new(move |d| {
            d.tasks[0].retry = DeclaredTaskRetry::RetryOn {
                codes: retryable_codes(),
                max_attempts: 4.into(),
                jitter_percent: 0.into(),
                backoff: DeclaredBackoff::Fixed {
                    intervals_micros: vec![60_000_000.into(); waits],
                },
            };
        }));
        assert_eq!(
            codes_of(fixture),
            vec![CheckProblemCode::RetryWaitCountMismatch],
            "{waits} waits for 3 retries"
        );
    }
}

/// A refused number of a task does not hide the shape of its retry policy:
/// each is reported. With attempts outside their bound only no wait at all
/// is a shape problem (the count of retries is not known).
#[test]
fn a_refused_number_of_a_task_does_not_hide_the_count_of_its_waits() {
    let cases: [(DeclaredNumber, DeclaredNumber, usize, Vec<CheckProblemCode>); 3] = [
        (
            0.into(),
            4.into(),
            0,
            vec![
                CheckProblemCode::DurationNotAboveZero,
                CheckProblemCode::RetryWaitCountMismatch,
            ],
        ),
        (
            30_000_000.into(),
            40_000.into(),
            0,
            vec![
                CheckProblemCode::ValueOutOfBound,
                CheckProblemCode::RetryWaitCountMismatch,
            ],
        ),
        (
            30_000_000.into(),
            40_000.into(),
            2,
            vec![CheckProblemCode::ValueOutOfBound],
        ),
    ];
    for (timeout, attempts, waits, expected) in cases {
        let shown = format!("timeout {timeout}, attempts {attempts}, {waits} waits");
        let mut fixture = Fixture::clean();
        fixture.declared_edits.push(Box::new(move |d| {
            d.tasks[0].timeout_micros = timeout;
            d.tasks[0].retry = DeclaredTaskRetry::RetryOn {
                codes: retryable_codes(),
                max_attempts: attempts,
                jitter_percent: 0.into(),
                backoff: DeclaredBackoff::Fixed {
                    intervals_micros: vec![60_000_000.into(); waits],
                },
            };
        }));
        assert_eq!(codes_of(fixture), expected, "{shown}");
    }
}

/// A timeout above its bound on a task that a durable body runs inline is
/// the one `VALUE_OUT_OF_BOUND` of the parse: the inline rule does not
/// compare a refused timeout with the wake-up time limit.
#[test]
fn an_inline_step_timeout_above_its_bound_is_one_value_out_of_bound() {
    let mut fixture = Fixture::clean();
    scan_of(&mut fixture).inline_step_tasks = vec![scanned(WaitTarget::Task("t.a".to_owned()))];
    fixture.declared_edits.push(Box::new(|d| {
        d.tasks[0].timeout_micros = DeclaredNumber::Whole(5_000_000_000_000);
    }));
    assert_eq!(codes_of(fixture), vec![CheckProblemCode::ValueOutOfBound]);
}

/// A run limit whose reuse delay is `delay_micros`.
fn run_limit_with_reuse_delay(delay_micros: DeclaredNumber) -> DeclaredRunLimit {
    DeclaredRunLimit {
        name: "lim".to_owned(),
        initial_max_open: 2.into(),
        place_reuse: Some(DeclaredPlaceReuse {
            delay_micros,
            counts_from: PlaceReuseStart::Take,
        }),
        when_full: RunLimitWhenFull::Refuse,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
        site: DefinitionSite::NotCaptured,
    }
}

/// The declared durations of a run limit, a run deadline, an end hook and a
/// schedule target reach the check wide: zero or below is
/// `DURATION_NOT_ABOVE_ZERO`, a fraction of a microsecond is
/// `DURATION_NOT_WHOLE_MICROSECONDS`, above the stored length is
/// `VALUE_OUT_OF_BOUND`; one problem each.
#[test]
fn every_declared_deadline_length_is_one_problem_of_its_cause() {
    let edits: [(&str, NumberEdit); 4] = [
        ("place reuse", |d, n| {
            d.run_limits.push(run_limit_with_reuse_delay(n));
        }),
        ("run deadline", |d, n| {
            d.workflow_versions[0].run_deadline = DeclaredRunDeadline::AfterDueMicros(n);
        }),
        ("hook deadline", |d, n| {
            d.workflow_versions[0].run_hooks.push(
                perennial_core_model::check_words::declared::DeclaredHookTarget::Task {
                    task_name: "t.b".to_owned(),
                    deadline: DeclaredHookDeadline::AfterEndMicros(n),
                },
            );
        }),
        ("schedule deadline", |d, n| {
            if let DeclaredScheduleTarget::Task {
                deadline_after_micros,
                ..
            } = &mut d.code_schedules.listed_mut()[0].target
            {
                *deadline_after_micros = Some(n);
            }
        }),
    ];
    let cases = [
        (
            DeclaredNumber::Whole(0),
            CheckProblemCode::DurationNotAboveZero,
        ),
        (
            DeclaredNumber::Whole(-1),
            CheckProblemCode::DurationNotAboveZero,
        ),
        (
            DeclaredNumber::WholeOutside64Bits {
                sign: crate::check::DeclaredSign::Negative,
                text: "-18446744073709551616".to_owned(),
            },
            CheckProblemCode::DurationNotAboveZero,
        ),
        (
            DeclaredNumber::NotWhole {
                text: "1.5".to_owned(),
            },
            CheckProblemCode::DurationNotWholeMicroseconds,
        ),
        (
            DeclaredNumber::Whole(i64::MAX),
            CheckProblemCode::ValueOutOfBound,
        ),
    ];
    for (label, edit) in edits {
        for (number, expected) in cases.clone() {
            let shown = format!("{label} {number}");
            let mut fixture = with_one_schedule();
            fixture
                .declared_edits
                .push(Box::new(move |d| edit(d, number)));
            assert_eq!(codes_of(fixture), vec![expected], "{shown}");
        }
    }
}

/// A cap whose limit and stripes are both refused gives a problem for each:
/// the bound 1..=64 of the stripes does not depend on the limit.
#[test]
fn a_refused_cap_limit_does_not_hide_its_refused_stripes() {
    let mut fixture = Fixture::clean();
    fixture.declared_edits.push(Box::new(|d| {
        d.queues[0].cap = DeclaredQueueCap::AtMost {
            limit: 0.into(),
            stripes: DeclaredStripes::Count(0.into()),
        };
    }));
    let Err(invalid) = fixture.checked() else {
        panic!("the check refuses the cap");
    };
    let details: Vec<&str> = invalid
        .problems
        .problems()
        .iter()
        .map(|problem| problem.detail.as_str())
        .collect();
    assert_eq!(details.len(), 2, "{details:?}");
    assert!(details
        .iter()
        .any(|detail| detail.starts_with("`cap` is 0")));
    assert!(details
        .iter()
        .any(|detail| detail.starts_with("`cap_stripes` is 0")));
}

/// A worker with no child process is reported also when the queues of the
/// definitions or the database settings are refused.
#[test]
fn refused_queues_or_database_settings_do_not_hide_a_worker_problem() {
    let no_children = |fixture: &mut Fixture| {
        fixture.worker.isolated = IsolatedProcessesSettings::NoProcesses;
        fixture.worker.shared_async = SharedProcessesSettings::NoProcesses;
    };
    let mut refused_queue = Fixture::clean();
    no_children(&mut refused_queue);
    refused_queue.defs.queues[0].priority = 0;
    let codes = codes_of(refused_queue);
    assert!(
        codes.contains(&CheckProblemCode::ValueOutOfBound)
            && codes.contains(&CheckProblemCode::WorkerHasNoChildProcesses),
        "{codes:?}"
    );
    let mut refused_url = Fixture::clean();
    no_children(&mut refused_url);
    refused_url.database_url = "mysql://nope".to_owned();
    let codes = codes_of(refused_url);
    assert!(
        codes.contains(&CheckProblemCode::DatabaseUrlMalformed)
            && codes.contains(&CheckProblemCode::WorkerHasNoChildProcesses),
        "{codes:?}"
    );
}

/// A worker name is a free text of 1 to 255 bytes with no control character: it
/// goes into log lines, pages and metric labels. The check refuses each other one, as the start does.
#[test]
fn a_worker_name_that_the_worker_start_refuses_is_a_problem_of_the_worker() {
    let longest = "w".repeat(255);
    let too_long = "w".repeat(256);
    for (name, code) in [
        ("", CheckProblemCode::NameInvalid),
        (too_long.as_str(), CheckProblemCode::NameInvalid),
        ("a\0b", CheckProblemCode::NameTextInvalid),
        ("a\nb", CheckProblemCode::NameTextInvalid),
        ("a\u{1b}[31mb", CheckProblemCode::NameTextInvalid),
        ("a\u{7f}b", CheckProblemCode::NameTextInvalid),
        ("a\u{85}b", CheckProblemCode::NameTextInvalid),
    ] {
        let mut fixture = Fixture::clean();
        fixture.worker.name = name.to_owned();
        assert_eq!(
            codes_and_subjects(fixture),
            vec![(code, "worker".to_owned())],
            "{name:?}"
        );
    }
    for name in ["orders", "my worker", "wörker", "-orders", longest.as_str()] {
        let mut fixture = Fixture::clean();
        fixture.worker.name = name.to_owned();
        let codes = codes_of(fixture);
        assert!(codes.is_empty(), "{name:?} gives {codes:?}");
    }
}

/// The problem of a worker name stands at the site of the worker and states
/// the name, and it hides no other problem of the worker.
#[test]
fn a_refused_worker_name_is_at_the_site_of_the_worker_beside_its_other_problems() {
    let site = DefinitionSite::Captured(source_location("app.py", 7, 3));
    let mut fixture = Fixture::clean();
    fixture.config_sites.worker = site.clone();
    fixture.worker.name = String::new();
    fixture.worker.prefetch_buffer = 2_147_483_648;
    let Err(invalid) = fixture.checked() else {
        panic!("the check refuses the name and the prefetch buffer");
    };
    let [buffer, name] = invalid.problems.problems() else {
        panic!("two problems: {:?}", invalid.problems);
    };
    assert_eq!(buffer.code, CheckProblemCode::ValueOutOfBound);
    assert_eq!(name.code, CheckProblemCode::NameInvalid);
    assert_eq!(name.location, site.location());
    assert!(
        name.detail.as_str().ends_with("the name is \"\""),
        "{}",
        name.detail.as_str()
    );
}

/// A separate app database at `url` whose relay waits as `relay_wake`.
fn separate_at(url: &str, relay_wake: RelayWakeManifest) -> AppDatabaseManifest {
    AppDatabaseManifest::Separate {
        database_url: perennial_core_model::manifest::core_database_url(url),
        schema: OutboxSchema::public(),
        relay_wake,
    }
}

/// The relay of an app database connects with its URL and with its session
/// URL. A text that the parser of a database URL refuses in either place is a
/// problem of its entry, each at the site of the entry.
#[test]
fn an_app_database_url_that_no_relay_can_read_is_a_problem_of_its_entry() {
    let site = DefinitionSite::Captured(source_location("app.py", 9, 1));
    for refused in [
        "",
        "mysql://u@h/d",
        "postgresql+asyncpg://u@h/d",
        "postgresql://u@h:0/d",
    ] {
        let mut fixture = Fixture::clean();
        fixture.config_sites.app_databases = vec![crate::client::NamedSite {
            name: "reports".to_owned(),
            site: site.clone(),
        }];
        fixture.app_databases = BTreeMap::from([
            (
                "reports".to_owned(),
                separate_at(refused, RelayWakeManifest::ListenOnDatabaseUrl),
            ),
            (
                "sales".to_owned(),
                separate_at(
                    "postgresql://u@h/sales",
                    RelayWakeManifest::ListenOnSessionUrl {
                        session_url: perennial_core_model::manifest::core_database_url(refused),
                    },
                ),
            ),
        ]);
        let Err(invalid) = fixture.checked() else {
            panic!("the check refuses {refused:?}");
        };
        let [reports, sales] = invalid.problems.problems() else {
            panic!("two problems for {refused:?}: {:?}", invalid.problems);
        };
        for problem in [reports, sales] {
            assert_eq!(problem.code, CheckProblemCode::DatabaseUrlMalformed);
        }
        assert_eq!(reports.subject.as_str(), "app database reports");
        assert_eq!(reports.location, site.location());
        assert!(reports.detail.as_str().starts_with("its URL is refused"));
        assert_eq!(sales.subject.as_str(), "app database sales");
        assert!(sales
            .detail
            .as_str()
            .starts_with("its relay session URL is refused"));
    }
}

/// An app database name is a PostgreSQL name of `[a-z][a-z0-9_]*`. Each other
/// name is a problem of its entry.
#[test]
fn an_app_database_name_outside_its_rule_is_a_problem_of_its_entry() {
    let too_long = "a".repeat(64);
    for (name, code) in [
        ("", CheckProblemCode::NameInvalid),
        (too_long.as_str(), CheckProblemCode::NameInvalid),
        ("Reports", CheckProblemCode::NameTextInvalid),
        ("9reports", CheckProblemCode::NameTextInvalid),
        ("re-ports", CheckProblemCode::NameTextInvalid),
        ("über", CheckProblemCode::NameTextInvalid),
    ] {
        let mut fixture = Fixture::clean();
        fixture.app_databases = BTreeMap::from([(
            name.to_owned(),
            separate_at("postgresql://u@h/d", RelayWakeManifest::ListenOnDatabaseUrl),
        )]);
        assert_eq!(
            codes_and_subjects(fixture),
            vec![(code, format!("app database {name}"))],
            "{name:?}"
        );
    }
}

/// An app has at most 64 app databases. A longer list is one problem, beside
/// the problems of its entries.
#[test]
fn a_list_of_more_than_64_app_databases_is_a_problem() {
    let listed = |count: usize| -> BTreeMap<String, AppDatabaseManifest> {
        (0..count)
            .map(|index| {
                (
                    format!("app_{index}"),
                    separate_at("postgresql://u@h/d", RelayWakeManifest::ListenOnDatabaseUrl),
                )
            })
            .collect()
    };
    let mut at_the_maximum = Fixture::clean();
    at_the_maximum.app_databases = listed(64);
    let codes = codes_of(at_the_maximum);
    assert!(codes.is_empty(), "{codes:?}");
    let mut above = Fixture::clean();
    above.app_databases = listed(65);
    let _replaced = above.app_databases.insert(
        "app_0".to_owned(),
        separate_at("mysql://u@h/d", RelayWakeManifest::ListenOnDatabaseUrl),
    );
    assert_eq!(
        codes_and_subjects(above),
        vec![
            (
                CheckProblemCode::DefinitionListAboveMaximum,
                "app databases".to_owned()
            ),
            (
                CheckProblemCode::DatabaseUrlMalformed,
                "app database app_0".to_owned()
            ),
        ]
    );
}

/// Refused queues of the definitions do not hide the refused settings of the
/// claim section that the worker owns.
#[test]
fn refused_queues_do_not_hide_the_refusals_of_the_claim_section() {
    let mut fixture = Fixture::clean();
    fixture.defs.queues[0].priority = 0;
    fixture.worker.prefetch_buffer = 2_147_483_648;
    let Err(invalid) = fixture.checked() else {
        panic!("the queue priority and the prefetch buffer are both refused");
    };
    let problems = invalid.problems.problems();
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(problems
        .iter()
        .all(|problem| { problem.code == CheckProblemCode::ValueOutOfBound }));
    assert!(problems
        .iter()
        .any(|problem| problem.subject.as_str() == "queue high"));
    assert!(problems
        .iter()
        .any(|problem| problem.subject.as_str() == "worker"));
}

/// The refused settings of two sections of a worker are both reported, each
/// with the code of its cause.
#[test]
fn every_refused_worker_section_is_reported_with_the_code_of_its_cause() {
    let mut fixture = Fixture::clean();
    fixture.worker.beat_interval = Duration::ZERO;
    fixture.scheduler = SchedulerSettings::RunScheduler {
        check_interval: Duration::from_millis(1_500),
    };
    assert_eq!(
        codes_of(fixture),
        vec![
            CheckProblemCode::DurationNotAboveZero,
            CheckProblemCode::DurationNotWholeSeconds,
        ]
    );
}

/// Every refused setting inside one worker section is reported, not only
/// the first: the profile, the recovery and the launch each give every one.
#[test]
fn every_refused_setting_of_one_worker_section_is_reported() {
    use std::os::unix::ffi::OsStringExt;
    let mut fixture = Fixture::clean();
    fixture.worker.isolated = IsolatedProcessesSettings::Processes {
        count: 0,
        recycle: RecycleSettings::NO_RECYCLE,
    };
    fixture.worker.shared_async =
        SharedProcessesSettings::Processes(SharedProcessSettings::of_spec(0, 1, Duration::ZERO));
    fixture.worker.beat_interval = Duration::ZERO;
    fixture.worker.self_stop_after = Duration::ZERO;
    fixture.worker.liveness_margin = Duration::ZERO;
    fixture.worker.launch.command.args = vec![std::ffi::OsString::from_vec(vec![0xff, 0xfe])];
    fixture.worker.child_process_start =
        crate::client::ChildProcessStartSettings::Within(Duration::ZERO);
    let codes = codes_of(fixture);
    // Profile: isolated count, shared async count, shared async drain time.
    // Recovery: beat interval, self stop, liveness margin.
    // Launch: the command and the child start hook.
    assert_eq!(codes.len(), 8, "{codes:?}");
    assert_eq!(
        codes
            .iter()
            .filter(|code| **code == CheckProblemCode::ValueOutOfBound)
            .count(),
        2
    );
    assert_eq!(
        codes
            .iter()
            .filter(|code| **code == CheckProblemCode::DurationNotAboveZero)
            .count(),
        5
    );
    assert_eq!(
        codes
            .iter()
            .filter(|code| **code == CheckProblemCode::TextNotUtf8)
            .count(),
        1
    );
}

/// A refused setting of the recovery section does not hide the order of the
/// beat interval and the self-stop time, when both are inside their bounds:
/// the refused claim lease (recovery section) and the refused prefetch
/// buffer (claim section) are listed with it.
#[test]
fn a_refused_claim_lease_does_not_hide_a_self_stop_that_is_not_above_the_beat() {
    let mut fixture = Fixture::clean();
    fixture.worker.claim_lease = Duration::ZERO;
    fixture.worker.beat_interval = Duration::from_secs(30);
    fixture.worker.self_stop_after = Duration::from_secs(30);
    fixture.worker.prefetch_buffer = 2_147_483_648;
    let codes = codes_of(fixture);
    let count = |wanted: CheckProblemCode| codes.iter().filter(|code| **code == wanted).count();
    assert_eq!(codes.len(), 3, "{codes:?}");
    assert_eq!(
        count(CheckProblemCode::DurationNotAboveZero),
        1,
        "{codes:?}"
    );
    assert_eq!(count(CheckProblemCode::ValueOutOfBound), 1, "{codes:?}");
    assert_eq!(
        count(CheckProblemCode::SelfStopNotAboveBeatInterval),
        1,
        "{codes:?}"
    );
}

/// A refused beat interval or self-stop time is its own problem, and the
/// order of the two is not read from a refused value.
#[test]
fn a_refused_beat_interval_gives_no_self_stop_order_problem() {
    let mut fixture = Fixture::clean();
    fixture.worker.beat_interval = Duration::ZERO;
    fixture.worker.self_stop_after = Duration::from_secs(30);
    assert_eq!(
        codes_of(fixture),
        vec![CheckProblemCode::DurationNotAboveZero]
    );
}

/// The detail of `SELF_STOP_NOT_ABOVE_BEAT_INTERVAL` prints both values in
/// microseconds, their real unit.
#[test]
fn a_self_stop_not_above_the_beat_names_both_values_in_microseconds() {
    let mut fixture = Fixture::clean();
    fixture.worker.beat_interval = Duration::from_secs(30);
    fixture.worker.self_stop_after = Duration::from_millis(12_500);
    let Err(invalid) = fixture.checked() else {
        panic!("the check refuses the self-stop time");
    };
    let problems = invalid.problems.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(
        problems[0].code,
        CheckProblemCode::SelfStopNotAboveBeatInterval
    );
    assert_eq!(
        problems[0].detail.as_str(),
        "self_stop_after is 12500000 microseconds; the beat interval is 30000000 microseconds"
    );
}

/// The detail of `WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT` prints the
/// slice, linger, and time limit in microseconds, their real unit.
#[test]
fn a_wake_up_slice_and_linger_not_below_the_limit_names_values_in_microseconds() {
    let mut fixture = Fixture::clean();
    fixture.worker.workflows = policy_with_slice(Duration::from_millis(58_500));
    let Err(invalid) = fixture.checked() else {
        panic!("the check refuses the wake-up slice and linger");
    };
    let problems = invalid.problems.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(
        problems[0].code,
        CheckProblemCode::WakeUpSliceAndLingerNotBelowTimeLimit
    );
    assert_eq!(
        problems[0].detail.as_str(),
        "time slice 58500000 microseconds plus linger 2000000 microseconds is not below the time limit 60000000 microseconds"
    );
}

/// The sign of a whole number outside the signed 64-bit range is its typed
/// field, not the first character of its text: a negative number writes
/// `a negative int of N bits` with no leading `-` and is still not above zero.
#[test]
fn the_sign_of_a_whole_number_outside_64_bits_is_a_typed_field() {
    let mut fixture = Fixture::clean();
    fixture.declared_edits.push(Box::new(|d| {
        d.tasks[0].timeout_micros = DeclaredNumber::WholeOutside64Bits {
            sign: crate::check::DeclaredSign::Negative,
            text: "a negative int of 5000 bits".to_owned(),
        };
    }));
    assert_eq!(
        codes_of(fixture),
        vec![CheckProblemCode::DurationNotAboveZero]
    );
}

/// A part of the launch command that is not UTF-8 text is
/// `TEXT_NOT_UTF8`, not a number out of its bound, and its subject names
/// the setting.
#[test]
fn a_command_part_that_is_not_utf8_is_text_not_utf8() {
    use std::os::unix::ffi::OsStringExt;
    let mut fixture = Fixture::clean();
    fixture.worker.launch.command.args = vec![std::ffi::OsString::from_vec(vec![0xff, 0xfe])];
    let Err(invalid) = fixture.checked() else {
        panic!("the command is refused");
    };
    let problems = invalid.problems.problems();
    assert_eq!(problems.len(), 1);
    assert_eq!(problems[0].code, CheckProblemCode::TextNotUtf8);
    assert_eq!(problems[0].subject.as_str(), "worker launch.command");
}

/// A length of the database settings with a part below a microsecond is
/// `DURATION_NOT_WHOLE_MICROSECONDS`.
#[test]
fn a_database_length_with_a_part_below_a_microsecond_is_duration_not_whole_microseconds() {
    let refusal = crate::client::ConnectInputsRefused::Duration {
        field:
            perennial_core_operations::client_calls::config::DatabaseDurationField::AcquireTimeout,
        cause: crate::client::DurationSettingRefused::NotWholeUnits,
    };
    assert_eq!(
        super::rules::database_problem_code_for_test(&refusal),
        CheckProblemCode::DurationNotWholeMicroseconds
    );
}

/// A wait of zero for a connection would refuse every call of the app, so the
/// check refuses the setting.
#[test]
fn a_wait_of_zero_for_a_connection_is_duration_not_above_zero() {
    let refusal = crate::client::ConnectInputsRefused::Duration {
        field:
            perennial_core_operations::client_calls::config::DatabaseDurationField::AcquireTimeout,
        cause: crate::client::DurationSettingRefused::NotAboveZero,
    };
    assert_eq!(
        super::rules::database_problem_code_for_test(&refusal),
        CheckProblemCode::DurationNotAboveZero
    );
}

/// A cancel grace on a blocking task of the shared mode is the core's
/// `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`, from both entries of the check:
/// the core reads the mode and the grace, so no client has to report it.
#[test]
fn a_grace_on_a_blocking_shared_task_is_refused_by_the_core_in_both_entries() {
    let thread_task_with_grace = |d: &mut DeclaredDefinitions| {
        if let DeclaredTaskPlacement::Queued {
            execution_mode,
            cancel_grace,
            ..
        } = &mut d.tasks[0].placement
        {
            *execution_mode = ExecutionMode::SharedThread;
            *cancel_grace = DeclaredCancelGrace::Microseconds(1_000_000.into());
        }
    };
    let mut fixture = Fixture::clean();
    // A blocking body, so that the mode of the task and its body agree.
    fixture.defs.tasks[0] = task("t.a", ExecutionMode::SharedThread);
    fixture
        .declared_edits
        .push(Box::new(thread_task_with_grace));
    assert_eq!(
        codes_of(fixture),
        vec![CheckProblemCode::CancelGraceOnBlockingSharedTask]
    );
    let mut defs = clean_definitions();
    defs.tasks[0] = task("t.a", ExecutionMode::SharedThread);
    let mut declared = DeclaredDefinitions::widened_for_test(&defs);
    thread_task_with_grace(&mut declared);
    let code = code_of(&defs);
    let inputs = crate::check::DefinitionInputs {
        family: ClientFamily::Python,
        definitions: &declared,
        code: &code,
        blueprints: &[],
        body_scans: &[],
        record_unions: &[],
        host_problems: &[],
    };
    let Err(invalid) = crate::check::check_definitions(&inputs) else {
        panic!("check_definitions refuses the grace");
    };
    let codes: Vec<CheckProblemCode> = invalid
        .problems
        .problems()
        .iter()
        .map(|problem| problem.code)
        .collect();
    assert!(
        codes.contains(&CheckProblemCode::CancelGraceOnBlockingSharedTask),
        "{codes:?}"
    );
}

/// A task whose name the names rule refuses has no body in the code of any
/// client, so it is one `NAME_INVALID`, with no `IMPLEMENTATION_NOT_LISTED`
/// beside it.
#[test]
fn a_task_with_a_refused_name_is_one_name_invalid() {
    for (name, database_step) in [
        (String::new(), false),
        ("t".repeat(300), false),
        ("t".repeat(300), true),
    ] {
        let mut fixture = Fixture::clean();
        let task_name = name.clone();
        fixture.declared_edits.push(Box::new(move |d| {
            let mut extra = d.tasks[1].clone();
            extra.name = task_name;
            if database_step {
                extra.placement = DeclaredTaskPlacement::DatabaseStep;
            }
            d.tasks.push(extra);
        }));
        assert_eq!(
            codes_of(fixture),
            vec![CheckProblemCode::NameInvalid],
            "a name of {} bytes, database step {database_step}",
            name.len()
        );
    }
}

/// Two declarations of one queue name in the definitions are one
/// `QUEUE_NAME_REPEATED`, also when the client starts no worker.
#[test]
fn a_queue_declared_twice_is_repeated_in_the_definitions_alone() {
    let defs = clean_definitions();
    let mut declared = DeclaredDefinitions::widened_for_test(&defs);
    let mut second = declared.queues[0].clone();
    second.priority = 7.into();
    declared.queues.push(second);
    let code = code_of(&defs);
    let inputs = crate::check::DefinitionInputs {
        family: ClientFamily::Python,
        definitions: &declared,
        code: &code,
        blueprints: &[],
        body_scans: &[],
        record_unions: &[],
        host_problems: &[],
    };
    let Err(invalid) = crate::check::check_definitions(&inputs) else {
        panic!("check_definitions refuses the repeated queue");
    };
    let codes: Vec<CheckProblemCode> = invalid
        .problems
        .problems()
        .iter()
        .map(|problem| problem.code)
        .collect();
    assert_eq!(codes, vec![CheckProblemCode::QueueNameRepeated]);
}

/// One run limit name declared twice with two scopes is one
/// `RUN_LIMIT_NAME_REPEATED`: a binding to that name is not compared with
/// one of the two declarations as if it were the limit.
#[test]
fn a_run_limit_declared_twice_with_two_scopes_is_one_run_limit_name_repeated() {
    let mut fixture = Fixture::clean();
    fixture.declared_edits.push(Box::new(|d| {
        let declared = |scope: RunLimitScope, key_field: Option<&str>| DeclaredRunLimit {
            name: "lim".to_owned(),
            initial_max_open: 2.into(),
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: key_field.map(str::to_owned),
            scope,
            site: DefinitionSite::NotCaptured,
        };
        d.run_limits = vec![
            declared(RunLimitScope::WholeLimit, None),
            declared(RunLimitScope::InputField, Some("k")),
        ];
        if let DeclaredTaskPlacement::Queued { run_limit, .. } = &mut d.tasks[1].placement {
            *run_limit = Some(RunLimitBinding {
                limit_name: "lim".to_owned(),
                scope: RunLimitScope::WholeLimit,
            });
        }
    }));
    assert_eq!(
        codes_of(fixture),
        vec![CheckProblemCode::RunLimitNameRepeated]
    );
}

/// A version whose form is not the form of its workflow, whose client
/// registered its body in the form of the version, is one
/// `WORKFLOW_FORM_MISMATCH`: the body rule looks the body up in the form of
/// the version, so it adds no `IMPLEMENTATION_NOT_LISTED`.
#[test]
fn a_version_of_another_form_than_its_workflow_is_one_workflow_form_mismatch() {
    let mut fixture = Fixture::clean();
    fixture.defs.workflow_versions[0].body = test_durable_body();
    assert_eq!(
        codes_of(fixture),
        vec![CheckProblemCode::WorkflowFormMismatch]
    );
}

#[test]
fn retention_and_default_retention_are_checked_against_bounds_and_retention_classes() {
    let mut bad_default = Fixture::clean();
    bad_default.declared_edits.push(Box::new(|d| {
        d.default_retention = Some(DeclaredRetention::Days(DeclaredNumber::Whole(999_999)));
    }));
    assert_eq!(
        codes_of(bad_default),
        vec![CheckProblemCode::ValueOutOfBound]
    );

    let mut unlisted_task = Fixture::clean();
    unlisted_task.declared_edits.push(Box::new(|d| {
        if let DeclaredTaskPlacement::Queued { retention, .. } = &mut d.tasks[0].placement {
            *retention = Some(DeclaredRetention::Days(DeclaredNumber::Whole(30)));
        }
    }));
    assert_eq!(
        codes_of(unlisted_task),
        vec![CheckProblemCode::DefinitionReferencedNotListed]
    );

    let mut unlisted_wf = Fixture::clean();
    unlisted_wf.declared_edits.push(Box::new(|d| {
        d.workflow_versions[0].retention = Some(DeclaredRetention::Forever);
    }));
    assert_eq!(
        codes_of(unlisted_wf),
        vec![CheckProblemCode::DefinitionReferencedNotListed]
    );
}

fn source_location(file: &str, line: u32, column: u32) -> SourceLocation {
    SourceLocation::new(file, line, column).expect("a source location")
}

fn problems_with_location(fixture: Fixture) -> Vec<CheckProblem> {
    match fixture.checked() {
        Ok(_) => Vec::new(),
        Err(invalid) => invalid.problems.problems().to_vec(),
    }
}

#[test]
fn a_definition_problem_carries_the_captured_site_of_the_definition() {
    let site = source_location("app/tasks.py", 12, 5);
    let mut fixture = Fixture::clean();
    fixture.declared_edits.push(Box::new({
        let site = site.clone();
        move |declared| {
            declared.tasks[0].site = DefinitionSite::Captured(site);
            declared.tasks[0].timeout_micros = DeclaredNumber::Whole(0);
        }
    }));
    let problems = problems_with_location(fixture);
    let problem = problems
        .iter()
        .find(|problem| problem.code == CheckProblemCode::DurationNotAboveZero)
        .expect("the task timeout is out of bound");
    assert_eq!(problem.location, ProblemLocation::at_source(site));
}

#[test]
fn a_node_problem_carries_the_captured_site_of_the_node_making_call() {
    let site = source_location("app/flows.ts", 21, 3);
    let mut fixture = Fixture::clean();
    set_blueprint(
        &mut fixture,
        bp(vec![node(1, "a", vec![]), node(2, "a", vec![])], both_end()),
    );
    fixture.blueprints[0]
        .node_sites
        .insert(2, DefinitionSite::Captured(site.clone()));
    let problems = problems_with_location(fixture);
    let problem = problems
        .iter()
        .find(|problem| problem.code == CheckProblemCode::NodeIdRepeated)
        .expect("the second node repeats the id");
    assert_eq!(problem.location, ProblemLocation::at_source(site));
}

#[test]
fn a_problem_of_the_join_of_a_node_names_the_node_and_points_at_the_call_that_made_it() {
    let site = source_location("app/flows.ts", 34, 7);
    let mut fixture = Fixture::clean();
    let waiting = node(2, "b", vec![GraphEdge::succeeded(1)]).with_join_rule(
        perennial_core_store::workflow_engine::graph_runtime::GraphJoinRule::QuorumOf {
            min_met: 2,
        },
    );
    set_blueprint(
        &mut fixture,
        bp(
            vec![node(1, "a", vec![]), waiting],
            GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        ),
    );
    fixture.blueprints[0]
        .node_sites
        .insert(2, DefinitionSite::Captured(site.clone()));
    let problems = problems_with_location(fixture);
    let problem = problems
        .iter()
        .find(|problem| problem.code == CheckProblemCode::QuorumAboveDependencyCount)
        .expect("the quorum is above the members of the join");
    assert_eq!(
        problem.detail.as_str(),
        "the join that the node `b` waits for needs 2 members, and it has 1"
    );
    assert_eq!(problem.location, ProblemLocation::at_source(site));
}

#[test]
fn a_body_scan_problem_carries_the_captured_site_of_the_call() {
    let site = source_location("app/flows.py", 42, 9);
    let mut fixture = Fixture::clean();
    scan_of(&mut fixture).step_calls = vec![ScannedCall::new(
        WaitTarget::Task("t.b".to_owned()),
        DefinitionSite::Captured(site.clone()),
    )];
    let problems = problems_with_location(fixture);
    let problem = problems
        .iter()
        .find(|problem| problem.code == CheckProblemCode::StepCallNotInDefinitions)
        .expect("the scan names a task that the version does not list");
    assert_eq!(problem.location, ProblemLocation::at_source(site));
}

#[test]
fn a_configuration_problem_carries_the_captured_site_of_the_configuration_part() {
    let site = source_location("app/settings.py", 8, 1);
    let mut fixture = Fixture::clean();
    fixture.database_url = "not a database url".to_owned();
    fixture.config_sites.database = DefinitionSite::Captured(site.clone());
    let problems = problems_with_location(fixture);
    let problem = problems
        .iter()
        .find(|problem| problem.code == CheckProblemCode::DatabaseUrlMalformed)
        .expect("the database URL is refused");
    assert_eq!(problem.location, ProblemLocation::at_source(site));
}

/// The clean fixture of a client that exports its spans to `endpoint`.
fn fixture_with_endpoint(endpoint: &str) -> Fixture {
    let text = OtlpEndpointText::new(endpoint.to_owned()).expect("a text in the bounds");
    Fixture {
        otlp_trace: OtlpEndpoint::Endpoint(text),
        ..Fixture::clean()
    }
}

/// An endpoint to which no span can be sent is a problem of the telemetry
/// setting, with a worker and without one. The problem does not repeat the
/// text: it can hold a password.
#[test]
fn an_otlp_endpoint_that_is_no_absolute_http_url_is_value_out_of_bound() {
    let site = source_location("app/settings.py", 12, 1);
    for (endpoint, worker_presence) in [
        (
            "http://user:pw@collector:4318/v1/traces\n",
            WorkerPresence::Present,
        ),
        (
            "http://user:pw@collector:4318/v1/traces\n",
            WorkerPresence::Absent,
        ),
        ("http://user:pw@a b/v1/traces", WorkerPresence::Present),
        ("user:pw@collector:4318", WorkerPresence::Present),
        ("collector:4318", WorkerPresence::Present),
        ("/v1/traces", WorkerPresence::Present),
        ("ftp://user:pw@collector/v1/traces", WorkerPresence::Present),
    ] {
        let mut fixture = fixture_with_endpoint(endpoint);
        fixture.worker_presence = worker_presence;
        fixture.config_sites.telemetry = DefinitionSite::Captured(site.clone());

        let problems = problems_with_location(fixture);

        let [problem] = problems.as_slice() else {
            panic!("one problem of {endpoint:?}, not {problems:?}");
        };
        assert_eq!(problem.code, CheckProblemCode::ValueOutOfBound);
        assert_eq!(problem.subject.as_str(), "telemetry");
        assert_eq!(problem.location, ProblemLocation::at_source(site.clone()));
        assert!(!problem.detail.as_str().contains("pw"), "{problem:?}");
    }
}

/// An `http` or `https` URL with a host passes, also with no path, with a
/// password and with an address in place of a name.
#[test]
fn an_otlp_endpoint_that_is_an_absolute_http_url_has_no_problem() {
    for endpoint in [
        "http://127.0.0.1:4318",
        "http://collector:4318/v1/traces",
        "https://user:pw@collector.example/v1/traces?tenant=a",
        "http://[::1]:4318/v1/traces",
        "HTTP://collector:4318/v1/traces",
    ] {
        assert_eq!(
            problems_with_location(fixture_with_endpoint(endpoint)),
            Vec::new(),
            "{endpoint:?}"
        );
    }
}

#[test]
fn a_live_finding_about_a_definition_carries_its_site_and_a_server_finding_names_its_cause() {
    use crate::live_check::findings::{live_problems_of, LiveFinding, LiveSites};
    let site = source_location("app/app.py", 30, 1);
    let mut defs = clean_definitions();
    defs.run_limits.push(RunLimitDeclaration {
        name: "lim".to_owned(),
        initial_max_open: 3,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    });
    let mut declared = DeclaredDefinitions::widened_for_test(&defs);
    declared.run_limits[0].site = DefinitionSite::Captured(site.clone());
    let config_sites = crate::client::ConfigSites::not_captured();
    let sites = LiveSites::of(&declared, &config_sites);
    let finding = LiveFinding::RunLimitMaxOpenDiffersFromSeed {
        limit: "lim".to_owned(),
        live_max_open: 2,
        seed_max_open: 3,
    };
    let problem = live_problems_of(&finding, &sites);
    assert_eq!(problem.location, ProblemLocation::at_source(site));
    let server = live_problems_of(&LiveFinding::IdleTransactionTimeoutOff, &sites);
    assert_eq!(
        server.location,
        ProblemLocation::no_source(NoSourceCause::ServerSetting)
    );
}
