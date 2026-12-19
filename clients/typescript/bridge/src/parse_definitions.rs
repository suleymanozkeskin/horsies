//! Parse JSON definitions, blueprints, task checks, durable body scans, and
//! host check problems from TypeScript into `horsies_core::definitions` and
//! `horsies_core::check` boundary structs.

use std::time::Duration;

use horsies_core::catalog::BuiltInCode;
use horsies_core::check::{
    BodyKind, BuiltBlueprint, CheckSubject, ClientCheckCode, ClientCheckCodeRefused,
    ClientCheckProblem, DurableBodyScan, RecordLiteralField, RecordMemberShape,
    RecordUnionDeclaration, RetryCodeDeclaration, RetryDeclaration, TaskCheckDeclaration,
};
use horsies_core::definitions::{
    parse_schedule_pattern, AppDefinitions, ClusterCapDeclaration, ClusterSettingsDeclaration,
    CodeScheduleDeclaration, DeclaredDatabaseStepOptions, DeclaredMaxDelay, DeclaredMicroseconds,
    DeclaredRetry, DeclaredTaskOptions, EndHookDeadline, ExecutionMode, HookTargetSpec,
    QueueDeclaration, RetentionClassDeclaration, RetentionFamily, RetentionKind, RetryCodeScope,
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, ScheduleTargetSpec,
    SegmentStepLimit, SignalDeclaration, TaskDeclaration, TaskOptionsSpec, TaskPlacement,
    WaitTarget, WorkflowDeclaration, WorkflowForm, WorkflowRunDeadline, WorkflowVersionBody,
    WorkflowVersionDeclaration,
};
use horsies_core::host::parse_graph_blueprint_data;
use serde::Deserialize;

use crate::call::thrown::NativeThrown;

/// Why a definitions bundle was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BundleRefused {
    /// The text is not a bundle, or a value of it is outside its bound.
    Malformed(String),
    /// A host problem carries a code that is not a client check code: the
    /// package built a problem that only the core finds. A defect of the
    /// package, never an error of the app.
    HostProblemCodeNotOfAClient {
        index: usize,
        refused: ClientCheckCodeRefused,
    },
}

impl From<String> for BundleRefused {
    fn from(rule: String) -> Self {
        Self::Malformed(rule)
    }
}

impl BundleRefused {
    /// The defect that the refusal is, for the call `call`. Pure.
    pub fn defect_of(self, call: &str) -> NativeThrown {
        match self {
            Self::Malformed(rule) => NativeThrown::ClientDefect {
                subject: call.to_owned(),
                rule,
            },
            Self::HostProblemCodeNotOfAClient { index, refused } => NativeThrown::ClientDefect {
                subject: format!("{call}: host_problems[{index}].code"),
                rule: refused.to_string(),
            },
        }
    }
}

/// Full definitions bundle sent across N-API for `check`, `Horsies.create`,
/// and `TestRuntime.create`.
#[derive(Debug, Deserialize)]
pub struct DefinitionsBundleDto {
    pub definitions: AppDefinitionsDto,
    #[serde(default)]
    pub queues: Vec<QueueDeclarationDto>,
    #[serde(default)]
    pub task_checks: Vec<TaskCheckDto>,
    #[serde(default)]
    pub body_scans: Vec<BodyScanDto>,
    #[serde(default)]
    pub record_unions: Vec<RecordUnionDto>,
    #[serde(default)]
    pub blueprints: Vec<BlueprintDto>,
    #[serde(default)]
    pub host_problems: Vec<HostProblemDto>,
}

/// Parsed bundle ready for `check_definitions`, `check_client`, or `TestRuntimeInputs`.
pub struct ParsedDefinitionsBundle {
    /// The definitions with the queues of the bundle as their declared queues.
    pub definitions: AppDefinitions,
    pub task_checks: Vec<TaskCheckDeclaration>,
    pub body_scans: Vec<DurableBodyScan>,
    pub record_unions: Vec<RecordUnionDeclaration>,
    pub blueprints: Vec<BuiltBlueprint>,
    pub host_problems: Vec<ClientCheckProblem>,
}

#[derive(Debug, Deserialize)]
pub struct AppDefinitionsDto {
    pub retention_classes: Vec<RetentionClassDto>,
    pub error_codes: Vec<String>,
    pub run_limits: Vec<RunLimitDto>,
    pub tasks: Vec<TaskDto>,
    pub workflows: Vec<WorkflowDto>,
    pub workflow_versions: Vec<WorkflowVersionDto>,
    pub code_schedules: Vec<CodeScheduleDto>,
    pub cluster_settings: ClusterSettingsDto,
}

#[derive(Debug, Deserialize)]
pub struct QueueDeclarationDto {
    pub name: String,
    pub priority: i16,
    pub permit_limit: Option<i32>,
    pub stripe_count: Option<i16>,
}

#[derive(Debug, Deserialize)]
pub struct RetentionClassDto {
    pub family: String,
    pub kind: String,
    pub days: Option<i16>,
}

#[derive(Debug, Deserialize)]
pub struct RetentionKindDto {
    pub kind: String,
    pub days: Option<i16>,
}

#[derive(Debug, Deserialize)]
pub struct RunLimitDto {
    pub name: String,
    pub initial_max_open: i32,
    pub place_reuse_after_us: Option<u64>,
    pub when_full: String,
    pub key_field: Option<String>,
    pub scope: String,
}

#[derive(Debug, Deserialize)]
pub struct RunLimitBindingDto {
    pub limit_name: String,
    pub scope: String,
}

#[derive(Debug, Deserialize)]
pub struct RetryDto {
    pub kind: String,
    pub max_retries: u32,
    pub jitter_pct: u8,
    pub retry_for: Vec<String>,
    pub intervals_us: Option<Vec<u64>>,
    pub base_us: Option<u64>,
    pub max_delay_us: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct TaskDto {
    pub name: String,
    pub kind: String,
    pub queue_name: Option<String>,
    pub execution_mode: Option<String>,
    pub run_limit: Option<RunLimitBindingDto>,
    pub timeout_micros: Option<u64>,
    pub cancel_grace_micros: Option<u64>,
    pub retry: Option<RetryDto>,
    #[serde(default)]
    pub published_value_names: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct SignalDto {
    pub name: String,
    pub buffer_limit: i32,
}

#[derive(Debug, Deserialize)]
pub struct WorkflowDto {
    pub name: String,
    pub form: String,
    #[serde(default)]
    pub signals: Vec<SignalDto>,
    #[serde(default)]
    pub published_value_names: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct WorkflowVersionDto {
    pub workflow_name: String,
    pub version: i16,
    pub form: String,
    pub wake_up_queue: String,
    pub wake_up_priority: i16,
    pub execution_mode: String,
    pub run_limit: Option<RunLimitBindingDto>,
    pub run_deadline_us: Option<u64>,
    pub max_steps_per_segment: Option<u32>,
    #[serde(default)]
    pub observed_definitions: Vec<WaitTargetDto>,
    #[serde(default)]
    pub sent_definitions: Vec<WaitTargetDto>,
    #[serde(default)]
    pub run_hooks: Vec<HookTargetDto>,
    #[serde(default)]
    pub step_definitions: Vec<WaitTargetDto>,
    #[serde(default)]
    pub signals: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
pub enum WaitTargetDto {
    #[serde(rename = "TASK")]
    Task { name: String },
    #[serde(rename = "WORKFLOW")]
    Workflow { name: String },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
pub enum HookTargetDto {
    #[serde(rename = "TASK")]
    Task {
        task_name: String,
        deadline_us: Option<u64>,
    },
    #[serde(rename = "WORKFLOW_VERSION")]
    WorkflowVersion { workflow_name: String, version: i16 },
}

#[derive(Debug, Deserialize)]
pub struct CodeScheduleDto {
    pub name: String,
    pub target: ScheduleTargetDto,
    pub pattern_json: String,
    pub time_zone: String,
    pub catch_up: i32,
    /// UTF-8 JSON bytes of the schedule's stored plain input.
    pub input_utf8: String,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind")]
pub enum ScheduleTargetDto {
    #[serde(rename = "TASK")]
    Task {
        task_name: String,
        priority: Option<i16>,
        deadline_after_us: Option<u64>,
        retention: RetentionKindDto,
    },
    #[serde(rename = "WORKFLOW")]
    Workflow {
        workflow_name: String,
        version: i16,
        retention: RetentionKindDto,
    },
}

#[derive(Debug, Deserialize)]
pub struct ClusterCapDto {
    pub limit: i32,
    pub stripes: Option<i16>,
}

#[derive(Debug, Deserialize)]
pub struct ClusterSettingsDto {
    pub stored_value_limit: i64,
    pub cluster_cap: Option<ClusterCapDto>,
    pub worker_snapshot_days: i16,
    pub incident_record_days: i16,
    pub request_record_days: i16,
    pub batches_at_once: i32,
    pub lock_entries_for_other_apps: u32,
}

#[derive(Debug, Deserialize)]
pub struct TaskCheckDto {
    pub task_name: String,
    pub timeout_us: u64,
    pub declared_error_codes: Vec<String>,
    pub retry_codes: Option<Vec<RetryCodeDto>>,
}

#[derive(Debug, Deserialize)]
pub struct RetryCodeDto {
    pub kind: String,
    pub code: String,
}

#[derive(Debug, Deserialize)]
pub struct BodyScanDto {
    pub workflow_name: String,
    pub version: i16,
    pub body_kind: String,
    pub step_calls: Vec<WaitTargetDto>,
    pub observed_calls: Vec<WaitTargetDto>,
    pub sent_calls: Vec<WaitTargetDto>,
    pub inline_step_tasks: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct BlueprintDto {
    pub workflow_name: String,
    pub version: i16,
    /// UTF-8 JSON text of the check input.
    pub check_input_utf8: String,
    pub blueprint_json: String,
}

/// The typed subject of a host problem, as the wire carries it.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum CheckSubjectDto {
    Task {
        name: String,
    },
    WorkflowVersion {
        name: String,
        version: i16,
    },
    CheckInput {
        name: String,
        version: i16,
        index: u16,
    },
    Schedule {
        name: String,
    },
    AppModule {
        name: String,
    },
    Program,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordUnionDto {
    pub subject: String,
    pub location: String,
    pub members: Vec<RecordMemberDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordMemberDto {
    pub name: String,
    pub fields: Vec<String>,
    pub required: Vec<String>,
    #[serde(default)]
    pub literals: Vec<RecordLiteralDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordLiteralDto {
    pub name: String,
    pub values: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostProblemDto {
    pub code: String,
    pub subject: CheckSubjectDto,
    pub detail: String,
}

/// Parse a `DefinitionsBundleDto` JSON string into core structures.
pub fn parse_definitions_bundle_json(json: &str) -> Result<ParsedDefinitionsBundle, BundleRefused> {
    let dto: DefinitionsBundleDto = serde_json::from_str(json)
        .map_err(|err| format!("invalid definitions bundle JSON: {err}"))?;
    let queues = dto
        .queues
        .into_iter()
        .map(|q| QueueDeclaration {
            name: q.name,
            priority: q.priority,
            permit_limit: q.permit_limit,
            stripe_count: q.stripe_count,
        })
        .collect();
    let definitions = convert_app_definitions(dto.definitions, queues)?;
    let task_checks = dto
        .task_checks
        .into_iter()
        .map(convert_task_check)
        .collect::<Result<Vec<_>, _>>()?;
    let body_scans = dto
        .body_scans
        .into_iter()
        .map(convert_body_scan)
        .collect::<Result<Vec<_>, _>>()?;
    let record_unions = dto
        .record_unions
        .into_iter()
        .map(convert_record_union)
        .collect();
    let blueprints = dto
        .blueprints
        .into_iter()
        .map(convert_blueprint)
        .collect::<Result<Vec<_>, _>>()?;
    let host_problems = dto
        .host_problems
        .into_iter()
        .enumerate()
        .map(|(index, problem)| convert_host_problem(index, problem))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ParsedDefinitionsBundle {
        definitions,
        task_checks,
        body_scans,
        record_unions,
        blueprints,
        host_problems,
    })
}

fn convert_app_definitions(
    dto: AppDefinitionsDto,
    queues: Vec<QueueDeclaration>,
) -> Result<AppDefinitions, String> {
    let retention_classes = dto
        .retention_classes
        .into_iter()
        .map(convert_retention_class)
        .collect::<Result<Vec<_>, _>>()?;
    let run_limits = dto
        .run_limits
        .into_iter()
        .map(convert_run_limit)
        .collect::<Result<Vec<_>, _>>()?;
    let tasks = dto
        .tasks
        .into_iter()
        .map(convert_task)
        .collect::<Result<Vec<_>, _>>()?;
    let workflows = dto
        .workflows
        .into_iter()
        .map(convert_workflow)
        .collect::<Result<Vec<_>, _>>()?;
    let workflow_versions = dto
        .workflow_versions
        .into_iter()
        .map(convert_workflow_version)
        .collect::<Result<Vec<_>, _>>()?;
    let code_schedules = dto
        .code_schedules
        .into_iter()
        .map(convert_code_schedule)
        .collect::<Result<Vec<_>, _>>()?;
    let cluster_settings = convert_cluster_settings(dto.cluster_settings);
    Ok(AppDefinitions {
        queues,
        retention_classes,
        error_codes: dto.error_codes,
        run_limits,
        tasks,
        workflows,
        workflow_versions,
        code_schedules,
        cluster_settings,
    })
}

fn convert_retention_class(dto: RetentionClassDto) -> Result<RetentionClassDeclaration, String> {
    let family = match dto.family.as_str() {
        "TASK" => RetentionFamily::Task,
        "WORKFLOW" => RetentionFamily::Workflow,
        other => return Err(format!("unknown retention family {other:?}")),
    };
    let kind = convert_retention_kind(&dto.kind, dto.days)?;
    Ok(RetentionClassDeclaration { family, kind })
}

fn convert_retention_kind(kind: &str, days: Option<i16>) -> Result<RetentionKind, String> {
    match kind {
        "FOREVER" => Ok(RetentionKind::Forever),
        "PERIOD" => Ok(RetentionKind::Period {
            days: days.ok_or_else(|| "PERIOD retention requires days".to_owned())?,
        }),
        other => Err(format!("unknown retention kind {other:?}")),
    }
}

fn convert_run_limit(dto: RunLimitDto) -> Result<RunLimitDeclaration, String> {
    let when_full = match dto.when_full.as_str() {
        "WAIT" => RunLimitWhenFull::Wait,
        "REFUSE" => RunLimitWhenFull::Refuse,
        other => return Err(format!("unknown when_full {other:?}")),
    };
    let scope = parse_run_limit_scope(&dto.scope)?;
    Ok(RunLimitDeclaration {
        name: dto.name,
        initial_max_open: dto.initial_max_open,
        place_reuse_after: dto.place_reuse_after_us.map(Duration::from_micros),
        when_full,
        key_field: dto.key_field,
        scope,
    })
}

fn parse_run_limit_scope(text: &str) -> Result<RunLimitScope, String> {
    match text {
        "WHOLE_LIMIT" => Ok(RunLimitScope::WholeLimit),
        "INPUT_FIELD" => Ok(RunLimitScope::InputField),
        "CREATING_RUN" => Ok(RunLimitScope::CreatingRun),
        other => Err(format!("unknown run_limit_scope {other:?}")),
    }
}

fn convert_run_limit_binding(
    dto: Option<RunLimitBindingDto>,
) -> Result<Option<RunLimitBinding>, String> {
    match dto {
        None => Ok(None),
        Some(b) => Ok(Some(RunLimitBinding {
            limit_name: b.limit_name,
            scope: parse_run_limit_scope(&b.scope)?,
        })),
    }
}

fn parse_execution_mode(text: &str) -> Result<ExecutionMode, String> {
    match text {
        "ISOLATED" => Ok(ExecutionMode::Isolated),
        "SHARED_ASYNC" => Ok(ExecutionMode::SharedAsync),
        "SHARED_THREAD" => Ok(ExecutionMode::SharedThread),
        other => Err(format!("unknown execution_mode {other:?}")),
    }
}

fn convert_task(dto: TaskDto) -> Result<TaskDeclaration, String> {
    let retry = convert_declared_retry(dto.retry)?;
    let retry_codes = RetryCodeScope::AnyCustomCode;
    match dto.kind.as_str() {
        "QUEUED" => {
            let queue_name = dto
                .queue_name
                .ok_or_else(|| format!("QUEUED task {:?} missing queue_name", dto.name))?;
            let execution_mode =
                parse_execution_mode(dto.execution_mode.as_deref().ok_or_else(|| {
                    format!("QUEUED task {:?} missing execution_mode", dto.name)
                })?)?;
            let run_limit = convert_run_limit_binding(dto.run_limit)?;
            let timeout_micros = match dto.timeout_micros {
                Some(micros) => DeclaredMicroseconds::Set(micros),
                None => DeclaredMicroseconds::NotSet,
            };
            let cancel_grace_micros = match dto.cancel_grace_micros {
                Some(micros) => DeclaredMicroseconds::Set(micros),
                None => DeclaredMicroseconds::NotSet,
            };
            let options = match TaskOptionsSpec::of_declared(DeclaredTaskOptions {
                task_name: dto.name.clone(),
                queue: queue_name.clone(),
                execution: execution_mode,
                timeout_micros,
                cancel_grace_micros,
                retry,
                retry_codes,
            }) {
                Ok(spec) => spec,
                Err(_) => TaskOptionsSpec::from_encoded(b"{}".to_vec()),
            };
            Ok(TaskDeclaration {
                name: dto.name,
                placement: TaskPlacement::Queued {
                    queue_name,
                    execution_mode,
                    run_limit,
                },
                options,
                published_value_names: dto.published_value_names,
            })
        }
        "DATABASE_STEP" => {
            let timeout_micros = dto.timeout_micros.ok_or_else(|| {
                format!("DATABASE_STEP task {:?} missing timeout_micros", dto.name)
            })?;
            let options =
                match TaskOptionsSpec::of_declared_database_step(DeclaredDatabaseStepOptions {
                    task_name: dto.name.clone(),
                    timeout_micros,
                    retry,
                    retry_codes,
                }) {
                    Ok(spec) => spec,
                    Err(_) => TaskOptionsSpec::from_encoded(b"{}".to_vec()),
                };
            Ok(TaskDeclaration {
                name: dto.name,
                placement: TaskPlacement::DatabaseStep,
                options,
                published_value_names: dto.published_value_names,
            })
        }
        other => Err(format!("unknown task kind {other:?}")),
    }
}

fn convert_declared_retry(dto: Option<RetryDto>) -> Result<DeclaredRetry, String> {
    let Some(d) = dto else {
        return Ok(DeclaredRetry::NoRetry);
    };
    match d.kind.as_str() {
        "FIXED" => {
            let intervals = d
                .intervals_us
                .unwrap_or_default()
                .into_iter()
                .map(Duration::from_micros)
                .collect();
            Ok(DeclaredRetry::Fixed {
                intervals,
                max_retries: d.max_retries,
                jitter_percent: d.jitter_pct,
                retry_for: d.retry_for,
            })
        }
        "EXPONENTIAL" => {
            let base = Duration::from_micros(
                d.base_us
                    .ok_or_else(|| "EXPONENTIAL retry requires base_us".to_owned())?,
            );
            let max_delay = match d.max_delay_us {
                Some(us) => DeclaredMaxDelay::Duration(Duration::from_micros(us)),
                None => DeclaredMaxDelay::NoCap,
            };
            Ok(DeclaredRetry::Exponential {
                base,
                max_retries: d.max_retries,
                jitter_percent: d.jitter_pct,
                max_delay,
                retry_for: d.retry_for,
            })
        }
        other => Err(format!("unknown retry kind {other:?}")),
    }
}

fn convert_workflow(dto: WorkflowDto) -> Result<WorkflowDeclaration, String> {
    let form = match dto.form.as_str() {
        "GRAPH" => WorkflowForm::Graph,
        "DURABLE_FUNCTION" => WorkflowForm::DurableFunction,
        other => return Err(format!("unknown workflow form {other:?}")),
    };
    let signals = dto
        .signals
        .into_iter()
        .map(|s| SignalDeclaration {
            name: s.name,
            buffer_limit: s.buffer_limit,
        })
        .collect();
    Ok(WorkflowDeclaration {
        name: dto.name,
        form,
        signals,
        published_value_names: dto.published_value_names,
    })
}

fn convert_workflow_version(dto: WorkflowVersionDto) -> Result<WorkflowVersionDeclaration, String> {
    let run_deadline = match dto.run_deadline_us {
        Some(us) => WorkflowRunDeadline::AfterDue(Duration::from_micros(us)),
        None => WorkflowRunDeadline::NoDeadline,
    };
    let body = match dto.form.as_str() {
        "GRAPH" => WorkflowVersionBody::Graph,
        "DURABLE_FUNCTION" => {
            let raw = dto.max_steps_per_segment.unwrap_or(1_000);
            let segment_limit = SegmentStepLimit::new(raw).map_err(|err| err.to_string())?;
            WorkflowVersionBody::DurableFunction {
                segment_limit,
                observed_definitions: dto
                    .observed_definitions
                    .into_iter()
                    .map(convert_wait_target)
                    .collect(),
                sent_definitions: dto
                    .sent_definitions
                    .into_iter()
                    .map(convert_wait_target)
                    .collect(),
            }
        }
        other => return Err(format!("unknown workflow version form {other:?}")),
    };
    Ok(WorkflowVersionDeclaration {
        workflow_name: dto.workflow_name,
        version: dto.version,
        wake_up_queue: dto.wake_up_queue,
        wake_up_priority: dto.wake_up_priority,
        execution_mode: parse_execution_mode(&dto.execution_mode)?,
        run_limit: convert_run_limit_binding(dto.run_limit)?,
        run_deadline,
        body,
        run_hooks: dto.run_hooks.into_iter().map(convert_hook_target).collect(),
        step_definitions: dto
            .step_definitions
            .into_iter()
            .map(convert_wait_target)
            .collect(),
        signals: dto.signals,
    })
}

fn convert_wait_target(dto: WaitTargetDto) -> WaitTarget {
    match dto {
        WaitTargetDto::Task { name } => WaitTarget::Task(name),
        WaitTargetDto::Workflow { name } => WaitTarget::Workflow(name),
    }
}

fn convert_hook_target(dto: HookTargetDto) -> HookTargetSpec {
    match dto {
        HookTargetDto::Task {
            task_name,
            deadline_us,
        } => HookTargetSpec::Task {
            task_name,
            deadline: match deadline_us {
                Some(us) => EndHookDeadline::AfterEnd(Duration::from_micros(us)),
                None => EndHookDeadline::NoDeadline,
            },
        },
        HookTargetDto::WorkflowVersion {
            workflow_name,
            version,
        } => HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        },
    }
}

fn convert_code_schedule(dto: CodeScheduleDto) -> Result<CodeScheduleDeclaration, String> {
    let pattern = parse_schedule_pattern(&dto.pattern_json)
        .map_err(|err| format!("invalid schedule pattern {:?}: {err}", dto.pattern_json))?;
    let target = match dto.target {
        ScheduleTargetDto::Task {
            task_name,
            priority,
            deadline_after_us,
            retention,
        } => ScheduleTargetSpec::Task {
            task_name,
            priority,
            deadline_after: deadline_after_us.map(Duration::from_micros),
            retention: convert_retention_kind(&retention.kind, retention.days)?,
        },
        ScheduleTargetDto::Workflow {
            workflow_name,
            version,
            retention,
        } => ScheduleTargetSpec::Workflow {
            workflow_name,
            version,
            retention: convert_retention_kind(&retention.kind, retention.days)?,
        },
    };
    Ok(CodeScheduleDeclaration {
        name: dto.name,
        target,
        pattern,
        time_zone: dto.time_zone,
        catch_up: dto.catch_up,
        input: dto.input_utf8.into_bytes(),
    })
}

fn convert_cluster_settings(dto: ClusterSettingsDto) -> ClusterSettingsDeclaration {
    ClusterSettingsDeclaration {
        stored_value_limit: dto.stored_value_limit,
        cluster_cap: dto.cluster_cap.map(|c| ClusterCapDeclaration {
            limit: c.limit,
            stripes: c.stripes,
        }),
        worker_snapshot_days: dto.worker_snapshot_days,
        incident_record_days: dto.incident_record_days,
        request_record_days: dto.request_record_days,
        batches_at_once: dto.batches_at_once,
        lock_entries_for_other_apps: dto.lock_entries_for_other_apps,
    }
}

fn convert_record_union(dto: RecordUnionDto) -> RecordUnionDeclaration {
    RecordUnionDeclaration {
        subject: dto.subject,
        location: dto.location,
        members: dto
            .members
            .into_iter()
            .map(|member| RecordMemberShape {
                name: member.name,
                fields: member.fields,
                required: member.required,
                literals: member
                    .literals
                    .into_iter()
                    .map(|literal| RecordLiteralField {
                        name: literal.name,
                        values: literal.values,
                    })
                    .collect(),
            })
            .collect(),
    }
}

fn convert_task_check(dto: TaskCheckDto) -> Result<TaskCheckDeclaration, String> {
    let retry = match dto.retry_codes {
        None => RetryDeclaration::NoRetry,
        Some(list) => {
            let codes = list
                .into_iter()
                .map(convert_retry_code)
                .collect::<Result<Vec<_>, _>>()?;
            RetryDeclaration::RetryOn { codes }
        }
    };
    Ok(TaskCheckDeclaration {
        task_name: dto.task_name,
        timeout: Duration::from_micros(dto.timeout_us),
        declared_error_codes: dto.declared_error_codes,
        retry,
    })
}

fn convert_retry_code(dto: RetryCodeDto) -> Result<RetryCodeDeclaration, String> {
    match dto.kind.as_str() {
        "BUILT_IN" => {
            let built_in = BuiltInCode::ALL
                .iter()
                .copied()
                .find(|c| c.as_str() == dto.code)
                .ok_or_else(|| format!("unknown BuiltInCode {:?}", dto.code))?;
            Ok(RetryCodeDeclaration::BuiltIn(built_in))
        }
        "DECLARED" => Ok(RetryCodeDeclaration::Declared(dto.code)),
        other => Err(format!("unknown retry code kind {other:?}")),
    }
}

fn convert_body_scan(dto: BodyScanDto) -> Result<DurableBodyScan, String> {
    let body_kind = match dto.body_kind.as_str() {
        "ASYNC" => BodyKind::Async,
        "BLOCKING" => BodyKind::Blocking,
        other => return Err(format!("unknown body_kind {other:?}")),
    };
    Ok(DurableBodyScan {
        workflow_name: dto.workflow_name,
        version: dto.version,
        body_kind,
        step_calls: dto
            .step_calls
            .into_iter()
            .map(convert_wait_target)
            .collect(),
        observed_calls: dto
            .observed_calls
            .into_iter()
            .map(convert_wait_target)
            .collect(),
        sent_calls: dto
            .sent_calls
            .into_iter()
            .map(convert_wait_target)
            .collect(),
        inline_step_tasks: dto.inline_step_tasks,
    })
}

fn convert_blueprint(dto: BlueprintDto) -> Result<BuiltBlueprint, String> {
    let blueprint = parse_graph_blueprint_data(&dto.blueprint_json).map_err(|err| {
        format!(
            "invalid GraphBlueprintData for {} v{}: {err}",
            dto.workflow_name, dto.version
        )
    })?;
    Ok(BuiltBlueprint {
        workflow_name: dto.workflow_name,
        version: dto.version,
        check_input: dto.check_input_utf8.into_bytes(),
        blueprint,
    })
}

fn convert_host_problem(
    index: usize,
    dto: HostProblemDto,
) -> Result<ClientCheckProblem, BundleRefused> {
    let code = ClientCheckCode::from_wire_text(&dto.code)
        .map_err(|refused| BundleRefused::HostProblemCodeNotOfAClient { index, refused })?;
    let subject = match dto.subject {
        CheckSubjectDto::Task { name } => CheckSubject::Task { name },
        CheckSubjectDto::WorkflowVersion { name, version } => {
            CheckSubject::WorkflowVersion { name, version }
        }
        CheckSubjectDto::CheckInput {
            name,
            version,
            index,
        } => CheckSubject::CheckInput {
            name,
            version,
            index,
        },
        CheckSubjectDto::Schedule { name } => CheckSubject::Schedule { name },
        CheckSubjectDto::AppModule { name } => CheckSubject::AppModule { name },
        CheckSubjectDto::Program => CheckSubject::Program,
    };
    Ok(ClientCheckProblem::new(code, subject, &dto.detail))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_empty_definitions_bundle() {
        let json = r#"{
            "definitions": {
                "retention_classes": [],
                "error_codes": [],
                "run_limits": [],
                "tasks": [],
                "workflows": [],
                "workflow_versions": [],
                "code_schedules": [],
                "cluster_settings": {
                    "stored_value_limit": 1048576,
                    "cluster_cap": null,
                    "worker_snapshot_days": 7,
                    "incident_record_days": 30,
                    "request_record_days": 30,
                    "batches_at_once": 100,
                    "lock_entries_for_other_apps": 0
                }
            }
        }"#;
        let bundle = parse_definitions_bundle_json(json).expect("empty bundle parses");
        assert!(bundle.definitions.tasks.is_empty());
        assert!(bundle.blueprints.is_empty());
    }

    fn bundle_with_host_problem(code: &str) -> String {
        format!(
            r#"{{
            "definitions": {{
                "retention_classes": [], "error_codes": [], "run_limits": [], "tasks": [],
                "workflows": [], "workflow_versions": [], "code_schedules": [],
                "cluster_settings": {{
                    "stored_value_limit": 1048576, "cluster_cap": null,
                    "worker_snapshot_days": 7, "incident_record_days": 30,
                    "request_record_days": 30, "batches_at_once": 100,
                    "lock_entries_for_other_apps": 0
                }}
            }},
            "host_problems": [
                {{"code": "{code}", "subject": {{"kind": "PROGRAM"}}, "detail": "d"}}
            ]
        }}"#
        )
    }

    #[test]
    fn a_core_code_sent_as_a_host_problem_is_a_defect_of_the_package() {
        let Err(refused) = parse_definitions_bundle_json(&bundle_with_host_problem("NAME_INVALID"))
        else {
            panic!("a core code is not a client check code");
        };
        assert!(matches!(
            refused,
            BundleRefused::HostProblemCodeNotOfAClient { index: 0, .. }
        ));
        let NativeThrown::ClientDefect { subject, rule } = refused.defect_of("check") else {
            panic!("a core code in a host problem is a ClientDefect");
        };
        assert_eq!(subject, "check: host_problems[0].code");
        assert!(rule.contains("NAME_INVALID"), "{rule}");
    }

    #[test]
    fn a_client_code_sent_as_a_host_problem_is_kept() {
        let bundle =
            parse_definitions_bundle_json(&bundle_with_host_problem("DURABLE_BODY_READS_CLOCK"))
                .expect("a client check code parses");
        assert_eq!(bundle.host_problems.len(), 1);
    }
}
