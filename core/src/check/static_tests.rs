//! One test for each static rule of the core: a definition that makes the
//! problem and the clean definition that does not. Config rules run on a
//! worker manifest.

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

use serde_json::{json, Value};

use super::*;
use crate::broker::client_family::ClientFamily;
use crate::broker::registries::{
    ClusterSettingsDeclaration, CodeScheduleDeclaration, EndHookDeadline, ExecutionMode,
    HookTargetSpec, RetentionClassDeclaration, RetentionFamily, RetentionKind, RunLimitBinding,
    RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec, SignalDeclaration,
    TaskDeclaration, TaskKind, TaskOptionsSpec, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionDeclaration, RESERVED_END_REQUEST_SIGNAL,
    TEST_DURABLE_SEGMENT_LIMIT,
};
use crate::client::{ClientConfigData, LogFormat, MetricsPort, OtlpEndpoint, SendsAndStarts};
use crate::client::{TelemetrySettings, WorkerChoice};
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::defaults::GRAPH_NODE_COUNT_MAXIMUM;
use crate::core::task::fn_trait::{
    AsyncTaskFn, BlockingTaskFn, RawTaskResult, RegisteredTask, TaskMetadata,
};
use crate::core::workflow::WorkflowVersionNumber;
use crate::core::{PostgresConfig, TaskRegistry};
use crate::host::{
    AppCode, AppCodeParts, DurableBody, DurableBodyFuture, WorkflowCode, WorkflowCodeKey,
};
use crate::refusal::RegisteredName;
use crate::worker::executor::child_host::ChildStartHook;
use crate::worker::from_manifest::{AppCodec, AppDefinitions};
use crate::worker_manifest::tests::{full_profile, manifest, named, parsed};
use crate::worker_manifest::SchedulerChoice;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::durable::DurableBodyResult;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuilder, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};

struct Echo;

impl AsyncTaskFn for Echo {
    fn execute(
        &self,
        _args: &[u8],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async { RawTaskResult::Ok(crate::core::task::ResultBlocks::from_vec(Vec::new())) })
    }
}

struct Blocking;

impl BlockingTaskFn for Blocking {
    fn execute(&self, _args: &[u8]) -> RawTaskResult {
        RawTaskResult::Ok(crate::core::task::ResultBlocks::from_vec(Vec::new()))
    }
}

fn task(name: &str, mode: ExecutionMode) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        kind: TaskKind::Queued,
        queue_name: Some("default".to_owned()),
        execution_mode: Some(mode),
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        run_limit: None,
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
        segment_limit: crate::broker::registries::SegmentLimit::NoSegments,
        run_hooks: Vec::new(),
        step_definitions: steps,
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
        signals: signals.iter().map(|signal| (*signal).to_owned()).collect(),
    }
}

fn clean_definitions() -> AppDefinitions {
    let mut durable = version("wf.d", vec![WaitTarget::Task("t.a".to_owned())], &[]);
    durable.segment_limit = TEST_DURABLE_SEGMENT_LIMIT;
    AppDefinitions {
        retention_classes: Vec::new(),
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
        code_schedules: Vec::new(),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            cluster_cap_stripes: None,
            worker_snapshot_days: 7,
            incident_record_days: 7,
            request_record_days: 7,
            batches_at_once: 4,
        },
    }
}

fn one_task_blueprint() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            0,
            "a",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
    }
}

fn key(name: &str) -> WorkflowCodeKey {
    WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).expect("a short name"),
        version: WorkflowVersionNumber::new(1).expect("a version"),
    }
}

/// The code that implements every definition of `defs`.
fn code_of(defs: &AppDefinitions) -> AppCode {
    let mut tasks = TaskRegistry::new();
    for declared in &defs.tasks {
        let body = match declared.execution_mode {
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
    for declared in &defs.workflow_versions {
        let form = defs
            .workflows
            .iter()
            .find(|workflow| workflow.name == declared.workflow_name)
            .map(|workflow| workflow.form);
        let _ = match form {
            Some(WorkflowForm::DurableFunction) => workflows.register_durable(
                key(&declared.workflow_name),
                crate::broker::registries::TEST_DURABLE_SEGMENT_STEPS,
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
            _ => workflows.register_graph(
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

struct Fixture {
    defs: AppDefinitions,
    blueprints: Vec<BuiltBlueprint>,
    family: ClientFamily,
    code: Option<AppCode>,
    manifest: Value,
    database_url: String,
    scheduler: SchedulerChoice,
}

impl Fixture {
    fn clean() -> Self {
        Self {
            defs: clean_definitions(),
            blueprints: vec![BuiltBlueprint {
                workflow_name: "wf.g".to_owned(),
                version: 1,
                blueprint: one_task_blueprint(),
            }],
            family: ClientFamily::Python,
            code: None,
            manifest: manifest(&json!({"batch": full_profile()}), &named("batch")),
            database_url: "postgresql://u@h/d".to_owned(),
            scheduler: SchedulerChoice::NoScheduler,
        }
    }

    fn problems(self) -> Vec<CheckProblemCode> {
        let code = self.code.unwrap_or_else(|| code_of(&self.defs));
        let worker = WorkerChoice::Worker(Box::new(parsed(&self.manifest)));
        let config = ClientConfigData {
            database: PostgresConfig::from_database_url(self.database_url),
            app_databases: AppDatabasesManifest::try_from(BTreeMap::new()).expect("an empty set"),
            worker,
            scheduler: self.scheduler,
            telemetry: TelemetrySettings {
                logs: LogFormat::Text,
                metrics: MetricsPort::Off,
                otlp_trace: OtlpEndpoint::Off,
            },
            codec: AppCodec::PlainValues,
            sends_and_starts: SendsAndStarts::Allowed,
        };
        let inputs = ClientInputs {
            family: self.family,
            config,
            definitions: self.defs,
            code,
            host_problems: Vec::new(),
            blueprints: self.blueprints,
        };
        match check_client(inputs) {
            Ok(_) => Vec::new(),
            Err(invalid) => invalid
                .problems
                .problems()
                .iter()
                .map(|problem| problem.code)
                .collect(),
        }
    }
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
    f.blueprints[0].blueprint = blueprint;
}

fn both_end() -> GraphEndRule {
    GraphEndRule::all_of(
        Some(0),
        vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)],
    )
}

rule_case!(
    a_repeated_node_id_is_node_id_repeated,
    NodeIdRepeated,
    |f| {
        set_blueprint(
            &mut f,
            bp(vec![node(0, "a", vec![]), node(1, "a", vec![])], both_end()),
        );
    }
);

rule_case!(an_empty_node_id_is_node_id_invalid, NodeIdInvalid, |f| {
    set_blueprint(
        &mut f,
        bp(
            vec![node(0, "", vec![])],
            GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        ),
    );
});

rule_case!(
    an_outcome_of_a_node_that_is_no_dependency_is_node_input_not_a_dependency,
    NodeInputNotADependency,
    |f| {
        let mut second = GraphNodeSpec::task(1, "b", GraphTaskNodeSpec::new("t.a"), vec![]);
        if let crate::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) = &mut second.kind {
            spec.input_bindings = vec![NodeInputBinding::NodeOutcome {
                field: "x".to_owned(),
                source_step_seq: 0,
            }];
        }
        set_blueprint(&mut f, bp(vec![node(0, "a", vec![]), second], both_end()));
    }
);

rule_case!(
    a_quorum_above_the_members_is_quorum_above_dependency_count,
    QuorumAboveDependencyCount,
    |f| {
        set_blueprint(
            &mut f,
            bp(
                vec![node(0, "a", vec![])],
                GraphEndRule::quorum_of(Some(0), 3, vec![GraphEdge::succeeded(0)]),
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
                    i32::try_from(index).expect("a small index"),
                    &format!("n{index}"),
                    vec![],
                )
            })
            .collect();
        set_blueprint(
            &mut f,
            bp(
                nodes,
                GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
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
                vec![node(0, "a", vec![]), node(1, "b", vec![])],
                GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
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
                vec![node(0, "a", vec![]), node(1, "b", vec![])],
                GraphEndRule::any_of(
                    Some(0),
                    vec![GraphEdge::succeeded(0), GraphEdge::succeeded(1)],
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
            0,
            "w",
            GraphSignalWaitNodeSpec {
                signal_name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
                match_key_digest: None,
                until: GraphTimerTarget::after_duration(Duration::from_secs(5)),
                publish_as: None,
            },
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![wait],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(0)]),
            ),
        );
    }
);

rule_case!(
    a_run_limit_key_bound_from_a_node_is_run_limit_key_is_node_reference,
    RunLimitKeyIsNodeReference,
    |f| {
        let mut second = GraphNodeSpec::task(
            1,
            "b",
            GraphTaskNodeSpec::new("t.a"),
            vec![GraphEdge::succeeded(0)],
        );
        if let crate::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) = &mut second.kind {
            spec.run_limit_key_field = Some("x".to_owned());
            spec.input_bindings = vec![NodeInputBinding::NodeValue {
                field: "x".to_owned(),
                source_step_seq: 0,
            }];
        }
        set_blueprint(
            &mut f,
            bp(
                vec![node(0, "a", vec![]), second],
                GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
            ),
        );
    }
);

rule_case!(
    a_zero_sleep_is_duration_not_above_zero,
    DurationNotAboveZero,
    |f| {
        let sleep = GraphNodeSpec::sleep(
            0,
            "s",
            GraphTimerTarget::after_duration(Duration::ZERO),
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![sleep],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(0)]),
            ),
        );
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
        let mut big = GraphNodeSpec::task(0, "a", GraphTaskNodeSpec::new("t.a"), vec![]);
        if let crate::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) = &mut big.kind {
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
                GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
            ),
        );
    }
);

rule_case!(
    a_sleep_longer_than_the_run_deadline_is_sleep_longer_than_deadline,
    SleepLongerThanDeadline,
    |f| {
        let sleep = GraphNodeSpec::sleep(
            0,
            "s",
            GraphTimerTarget::after_duration(Duration::from_secs(7_200)),
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![sleep],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(0)]),
            ),
        );
    }
);

rule_case!(
    a_signal_wait_for_an_undeclared_signal_is_signal_not_declared,
    SignalNotDeclared,
    |f| {
        let wait = GraphNodeSpec::signal_wait(
            0,
            "w",
            GraphSignalWaitNodeSpec {
                signal_name: "nope".to_owned(),
                match_key_digest: None,
                until: GraphTimerTarget::after_duration(Duration::from_secs(5)),
                publish_as: None,
            },
            vec![],
        );
        set_blueprint(
            &mut f,
            bp(
                vec![wait],
                GraphEndRule::all_of(None, vec![GraphEdge::succeeded(0)]),
            ),
        );
    }
);

rule_case!(
    a_published_name_the_workflow_does_not_declare_is_published_value_not_declared,
    PublishedValueNotDeclared,
    |f| {
        let mut publishing = GraphNodeSpec::task(0, "a", GraphTaskNodeSpec::new("t.a"), vec![]);
        if let crate::workflow_engine::graph_runtime::GraphNodeKind::Task(spec) =
            &mut publishing.kind
        {
            spec.publish_as = Some("other".to_owned());
        }
        set_blueprint(
            &mut f,
            bp(
                vec![publishing],
                GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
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
        place_reuse_after: None,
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
        f.defs.tasks[0].run_limit = bind("lim", RunLimitScope::WholeLimit);
        f.defs.workflow_versions[0].run_limit = bind("lim", RunLimitScope::WholeLimit);
    }
);

rule_case!(
    a_limited_workflow_with_no_deadline_is_limited_workflow_without_deadline,
    LimitedWorkflowWithoutDeadline,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::WholeLimit)];
        f.defs.workflow_versions[0].run_limit = bind("lim", RunLimitScope::WholeLimit);
        f.defs.workflow_versions[0].run_deadline = WorkflowRunDeadline::NoDeadline;
    }
);

rule_case!(
    the_end_request_on_a_durable_function_is_signal_name_reserved,
    SignalNameReserved,
    |f| {
        f.defs.workflows[1].signals = vec![SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
        }];
    }
);

rule_case!(
    the_end_request_on_a_graph_is_signal_reply_on_graph,
    SignalReplyOnGraph,
    |f| {
        f.defs.workflows[0].signals.push(SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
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

fn with_retry_for(codes: &[&str]) -> TaskOptionsSpec {
    let text = json!({"retry_policy": {"max_retries": 1, "retry_for": codes}}).to_string();
    TaskOptionsSpec::from_encoded(text.into_bytes())
}

rule_case!(
    a_retry_code_that_nobody_declares_is_retry_code_not_declared_by_task,
    RetryCodeNotDeclaredByTask,
    |f| {
        f.defs.tasks[0].options = with_retry_for(&["UNKNOWN_CODE"]);
    }
);

rule_case!(
    a_retry_code_named_twice_is_retry_code_named_twice,
    RetryCodeNamedTwice,
    |f| {
        f.defs.tasks[0].options = with_retry_for(&["MY_ERROR", "MY_ERROR"]);
    }
);

rule_case!(an_empty_task_name_is_name_invalid, NameInvalid, |f| {
    f.defs.tasks[1].name = String::new();
});

rule_case!(
    a_hook_on_an_unlisted_task_is_definition_referenced_not_listed,
    DefinitionReferencedNotListed,
    |f| {
        f.defs.workflow_versions[0].run_hooks = vec![hook("t.missing")];
    }
);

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
        },
        retention_class: RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Forever,
        },
        pattern: "* * * * *".to_owned(),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
        input,
        request_digest: uuid::Uuid::nil(),
        next_fire_at: chrono::Utc::now(),
        config_hash: [0; 32],
    }
}

rule_case!(
    a_schedule_declared_twice_is_schedule_name_repeated,
    ScheduleNameRepeated,
    |f| {
        f.defs.code_schedules = vec![schedule("s", Vec::new()), schedule("s", Vec::new())];
        f.scheduler = SchedulerChoice::RunScheduler {
            check_interval_seconds: serde_json::from_value(json!(5)).expect("an interval"),
        };
    }
);

rule_case!(
    a_schedule_input_above_the_stored_limit_is_schedule_input_too_large,
    ScheduleInputTooLarge,
    |f| {
        f.defs.code_schedules = vec![schedule("s", vec![0; 2_000_000])];
    }
);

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

rule_case!(
    a_hook_on_a_task_keyed_by_a_field_is_run_limit_key_on_end_hook_target,
    RunLimitKeyOnEndHookTarget,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::InputField)];
        f.defs.tasks[1].run_limit = bind("lim", RunLimitScope::InputField);
        f.defs.workflow_versions[0].run_hooks = vec![hook("t.b")];
    }
);

rule_case!(
    a_binding_of_another_scope_is_run_limit_scope_invalid,
    RunLimitScopeInvalid,
    |f| {
        f.defs.run_limits = vec![limit("lim", RunLimitScope::WholeLimit)];
        f.defs.tasks[1].run_limit = bind("lim", RunLimitScope::CreatingRun);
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
        mismatched.tasks[0].execution_mode = Some(ExecutionMode::SharedThread);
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

fn patch(f: &mut Fixture, path: &[&str], value: Value) {
    let mut at = &mut f.manifest;
    for step in &path[..path.len() - 1] {
        at = &mut at[*step];
    }
    at[path[path.len() - 1]] = value;
}

rule_case!(
    a_worker_with_workflows_and_no_crash_limit_is_workflow_policy_missing,
    WorkflowPolicyMissing,
    |f| {
        patch(
            &mut f,
            &["recovery", "wake_up_crash_limit"],
            json!({"kind": "NOT_SET"}),
        );
    }
);

rule_case!(
    a_worker_profile_with_no_children_is_worker_has_no_child_processes,
    WorkerHasNoChildProcesses,
    |f| {
        let mut empty = full_profile();
        empty["isolated"] = json!({"kind": "NO_CHILDREN"});
        empty["shared_async"] = json!({"kind": "NO_CHILDREN"});
        empty["claim"]["per_queue_per_pass"] = json!({"kind": "NO_LIMIT"});
        patch(&mut f, &["profiles", "batch"], empty);
    }
);

rule_case!(
    a_slice_and_linger_not_below_the_limit_is_wake_up_slice_and_linger_not_below_time_limit,
    WakeUpSliceAndLingerNotBelowTimeLimit,
    |f| {
        patch(
            &mut f,
            &["recovery", "wake_up_time_slice_ms"],
            json!(58_000),
        );
    }
);

rule_case!(
    a_self_stop_not_above_the_beat_is_self_stop_not_above_beat_interval,
    SelfStopNotAboveBeatInterval,
    |f| {
        patch(&mut f, &["recovery", "beat_interval_ms"], json!(120_000));
    }
);

rule_case!(
    code_schedules_and_no_scheduler_are_scheduler_config_missing,
    SchedulerConfigMissing,
    |f| {
        f.defs.code_schedules = vec![schedule("s", Vec::new())];
    }
);

rule_case!(
    a_prefetch_buffer_with_a_cluster_cap_is_cluster_cap_with_prefetch,
    ClusterCapWithPrefetch,
    |f| {
        patch(&mut f, &["claim", "prefetch_buffer"], json!(5));
        patch(
            &mut f,
            &["claim", "cluster_wide_cap"],
            json!({"kind": "TASKS", "tasks": 10}),
        );
    }
);

rule_case!(
    a_queue_declared_twice_is_queue_name_repeated,
    QueueNameRepeated,
    |f| {
        let queue = json!({"name": "q", "priority": 5, "max_concurrency": {"kind": "NO_LIMIT"}});
        patch(
            &mut f,
            &["claim", "queues"],
            json!({"kind": "CUSTOM", "queues": [queue.clone(), queue]}),
        );
    }
);

rule_case!(
    more_step_connections_than_the_pool_are_database_step_connections_above_pool_size,
    DatabaseStepConnectionsAbovePoolSize,
    |f| {
        patch(
            &mut f,
            &[
                "profiles",
                "batch",
                "shared_async",
                "database_step_connections",
            ],
            json!(5),
        );
        patch(
            &mut f,
            &["profiles", "batch", "shared_async", "pool", "max_size"],
            json!({"kind": "CONNECTIONS", "connections": 2}),
        );
    }
);
