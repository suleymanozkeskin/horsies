//! Parse the JSON definitions bundle of the TypeScript client into the input
//! of the core's check: the definitions as the client declares them
//! ([`DeclaredDefinitions`]), the graphs that the builders gave, the scans of
//! the durable bodies, and the problems of the host checks.
//!
//! The bridge checks no bound and builds no stored task options. Every number
//! of a declaration is read wide ([`WideNumber`]) and every task option is
//! passed as given: the check refuses a number outside the bound of its field
//! (`VALUE_OUT_OF_BOUND`) and builds the definitions that registration reads.
//! A bundle that is not of its form is a defect of the package
//! ([`BundleRefused`]).

use std::collections::BTreeMap;

use perennial_core::catalog::BuiltInCode;
use perennial_core::check::{
    BodyKind, BuilderAnswer, BuiltBlueprint, CheckSubject, ClientCheckCode, ClientCheckCodeRefused,
    ClientCheckProblem, DeclaredBackoff, DeclaredCancelGrace, DeclaredClusterCap,
    DeclaredClusterSettings, DeclaredCodeSchedule, DeclaredCodeSchedules, DeclaredDefinitions,
    DeclaredErrorCode, DeclaredHookDeadline, DeclaredHookTarget, DeclaredMaxDelayMicros,
    DeclaredOnStopRequest, DeclaredOutputLimit, DeclaredPlaceReuse, DeclaredPublishedValue,
    DeclaredQueue, DeclaredQueueCap, DeclaredRetention, DeclaredRetentionClass,
    DeclaredRunDeadline, DeclaredRunLimit, DeclaredScheduleSet, DeclaredScheduleTarget,
    DeclaredSignal, DeclaredStoredValueLimit, DeclaredStripes, DeclaredTargetRetention,
    DeclaredTask, DeclaredTaskPlacement, DeclaredTaskRetry, DeclaredVersionBody, DeclaredWorkflow,
    DeclaredWorkflowVersion, DefinitionSite, DurableBodyScan, RecordLiteralField,
    RecordMemberShape, RecordUnionDeclaration, RetryCodeDeclaration, ScannedCall, SourceLocation,
};
use perennial_core::definitions::{
    ExecutionMode, PlaceReuseStart, RetentionFamily, RunLimitBinding, RunLimitScope,
    RunLimitWhenFull, SuspectedTasks, WaitTarget, WorkflowForm,
};
use perennial_core::host::MatchKeyRule;
use serde::Deserialize;

use crate::call::thrown::NativeThrown;
use crate::declared_number::WideNumber;

/// Why a definitions bundle was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BundleRefused {
    /// The text is not a bundle: a member is missing, of another type, or
    /// names a kind that the bundle has no form for.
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

/// Full definitions bundle sent across N-API for `check`, `Perennial.create`,
/// and `TestRuntime.create`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefinitionsBundleDto {
    pub definitions: DeclaredDefinitionsDto,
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
    /// The definitions as the client declares them.
    pub definitions: DeclaredDefinitions,
    pub body_scans: Vec<DurableBodyScan>,
    pub record_unions: Vec<RecordUnionDeclaration>,
    pub blueprints: Vec<BuiltBlueprint>,
    pub host_problems: Vec<ClientCheckProblem>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteDto {
    pub file: String,
    pub line: u32,
    pub column: u32,
}

fn convert_site(site: Option<SiteDto>) -> Result<DefinitionSite, String> {
    let Some(site) = site else {
        return Ok(DefinitionSite::NotCaptured);
    };
    let source = SourceLocation::new(&site.file, site.line, site.column)
        .map_err(|err| format!("invalid source location: {err}"))?;
    Ok(DefinitionSite::Captured(source))
}

fn convert_sites(
    sites: Option<Vec<Option<SiteDto>>>,
    expected: usize,
) -> Result<Vec<DefinitionSite>, String> {
    let Some(sites) = sites else {
        return Ok(vec![DefinitionSite::NotCaptured; expected]);
    };
    if sites.len() != expected {
        return Err(format!(
            "a site list has {} sites for {expected} entries",
            sites.len()
        ));
    }
    sites.into_iter().map(convert_site).collect()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclaredDefinitionsDto {
    pub queues: Vec<QueueDto>,
    pub retention_classes: Vec<RetentionClassDto>,
    pub default_retention: Option<RetentionDto>,
    pub error_codes: Vec<String>,
    #[serde(default)]
    pub error_code_sites: Option<Vec<Option<SiteDto>>>,
    pub run_limits: Vec<RunLimitDto>,
    pub tasks: Vec<TaskDto>,
    pub workflows: Vec<WorkflowDto>,
    #[serde(default)]
    pub workflow_sites: Option<Vec<Option<SiteDto>>>,
    #[serde(default)]
    pub workflow_signal_sites: Option<Vec<Option<Vec<Option<SiteDto>>>>>,
    #[serde(default)]
    pub workflow_published_value_sites: Option<Vec<Option<Vec<Option<SiteDto>>>>>,
    pub workflow_versions: Vec<WorkflowVersionDto>,
    /// `null`: the definitions have no schedule set.
    pub schedule_set: Option<ScheduleSetDto>,
    pub cluster_settings: ClusterSettingsDto,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

/// The size limit of one stored value.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum StoredValueLimitDto {
    #[serde(rename = "AT_MOST_BYTES")]
    AtMostBytes { bytes: WideNumber },
    #[serde(rename = "LARGEST_STORABLE")]
    LargestStorable,
}

fn convert_stored_value_limit(dto: StoredValueLimitDto) -> DeclaredStoredValueLimit {
    match dto {
        StoredValueLimitDto::AtMostBytes { bytes } => {
            DeclaredStoredValueLimit::AtMostBytes(bytes.declared())
        }
        StoredValueLimitDto::LargestStorable => DeclaredStoredValueLimit::LargestStorable,
    }
}

/// A cap of running tasks, of a queue or of the cluster.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum CapDto {
    #[serde(rename = "UNLIMITED")]
    Unlimited,
    /// `stripes`: `null` for the default stripes.
    #[serde(rename = "AT_MOST")]
    AtMost {
        limit: WideNumber,
        stripes: Option<WideNumber>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueDto {
    pub name: String,
    pub priority: WideNumber,
    pub cap: CapDto,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum RetentionDto {
    #[serde(rename = "FOREVER")]
    Forever,
    #[serde(rename = "PERIOD")]
    Period { days: WideNumber },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionClassDto {
    pub family: String,
    pub retention: RetentionDto,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlaceReuseDto {
    pub delay_us: WideNumber,
    pub counts_from: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunLimitDto {
    pub name: String,
    pub initial_max_open: WideNumber,
    pub place_reuse: Option<PlaceReuseDto>,
    pub when_full: String,
    pub key_field: Option<String>,
    pub scope: String,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunLimitBindingDto {
    pub limit_name: String,
    pub scope: String,
}

/// How much live output one attempt may store.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum OutputLimitDto {
    #[serde(rename = "AT_MOST")]
    AtMost { bytes: WideNumber },
    #[serde(rename = "UNLIMITED")]
    Unlimited,
}

/// Where a task runs. `null` / `NOT_SET` options are filled by the core check.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum TaskPlacementDto {
    #[serde(rename = "QUEUED")]
    Queued {
        queue_name: Option<String>,
        execution_mode: String,
        run_limit: Option<RunLimitBindingDto>,
        cancel_grace_micros: Option<WideNumber>,
        #[serde(default)]
        on_stop_request: Option<String>,
        #[serde(default)]
        output_limit: Option<Box<OutputLimitDto>>,
        retention: Option<RetentionDto>,
    },
    #[serde(rename = "DATABASE_STEP")]
    DatabaseStep,
}

/// A code that retries a task, as the client names it.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum RetryCodeDto {
    #[serde(rename = "BUILT_IN")]
    BuiltIn { code: String },
    #[serde(rename = "DECLARED")]
    Declared { code: String },
}

/// The waits of a retry policy. `max_delay_micros`: `null` for no cap.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum BackoffDto {
    #[serde(rename = "FIXED")]
    Fixed { intervals_micros: Vec<WideNumber> },
    #[serde(rename = "EXPONENTIAL")]
    Exponential {
        base_micros: WideNumber,
        max_delay_micros: Option<WideNumber>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum TaskRetryDto {
    #[serde(rename = "NOT_SET")]
    NotSet,
    #[serde(rename = "NO_RETRY")]
    NoRetry,
    #[serde(rename = "RETRY_ON")]
    RetryOn {
        codes: Vec<RetryCodeDto>,
        max_attempts: WideNumber,
        jitter_percent: WideNumber,
        backoff: BackoffDto,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDto {
    pub name: String,
    pub placement: TaskPlacementDto,
    pub timeout_micros: WideNumber,
    pub retry: TaskRetryDto,
    pub declared_error_codes: Vec<String>,
    #[serde(default)]
    pub declared_error_code_sites: Option<Vec<Option<SiteDto>>>,
    pub published_value_names: Vec<String>,
    #[serde(default)]
    pub published_value_sites: Option<Vec<Option<SiteDto>>>,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

/// Whether each send and each wait of a signal gives a match key.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MatchKeyRuleDto {
    NotTaken,
    Required,
}

impl MatchKeyRuleDto {
    const fn rule(self) -> MatchKeyRule {
        match self {
            Self::NotTaken => MatchKeyRule::NotTaken,
            Self::Required => MatchKeyRule::Required,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalDto {
    pub name: String,
    pub buffer_limit: WideNumber,
    pub match_key_rule: MatchKeyRuleDto,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowDto {
    pub name: String,
    pub form: String,
    pub signals: Vec<SignalDto>,
    pub published_value_names: Vec<String>,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

/// The form of a workflow version, with what only that form carries.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum VersionBodyDto {
    #[serde(rename = "GRAPH")]
    Graph { check_input_count: usize },
    #[serde(rename = "DURABLE_FUNCTION")]
    DurableFunction {
        max_steps_per_segment: WideNumber,
        observed_definitions: Vec<WaitTargetDto>,
        sent_definitions: Vec<WaitTargetDto>,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowVersionDto {
    pub workflow_name: String,
    pub version: WideNumber,
    pub wake_up_queue: Option<String>,
    pub wake_up_priority: Option<WideNumber>,
    pub execution_mode: String,
    pub run_limit: Option<RunLimitBindingDto>,
    pub retention: Option<RetentionDto>,
    pub run_deadline_us: Option<WideNumber>,
    pub body: VersionBodyDto,
    pub run_hooks: Vec<HookTargetDto>,
    pub step_definitions: Vec<WaitTargetDto>,
    pub signals: Vec<String>,
    #[serde(default)]
    pub site: Option<SiteDto>,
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
#[serde(tag = "kind", deny_unknown_fields)]
pub enum HookTargetDto {
    #[serde(rename = "TASK")]
    Task {
        task_name: String,
        deadline_us: Option<WideNumber>,
    },
    #[serde(rename = "WORKFLOW_VERSION")]
    WorkflowVersion {
        workflow_name: String,
        version: WideNumber,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodeScheduleDto {
    pub name: String,
    pub target: ScheduleTargetDto,
    pub pattern_json: String,
    pub time_zone: String,
    pub catch_up: WideNumber,
    /// UTF-8 JSON bytes of the schedule's stored plain input.
    pub input_utf8: String,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

/// `priority`: `null` for the priority of the task's queue.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ScheduleTargetDto {
    #[serde(rename = "TASK")]
    Task {
        task_name: String,
        priority: Option<WideNumber>,
        deadline_after_us: Option<WideNumber>,
        retention: RetentionDto,
    },
    #[serde(rename = "WORKFLOW")]
    Workflow {
        workflow_name: String,
        version: WideNumber,
        retention: RetentionDto,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleSetDto {
    pub name: String,
    pub schedules: Vec<CodeScheduleDto>,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSettingsDto {
    pub stored_value_limit: StoredValueLimitDto,
    pub cluster_cap: CapDto,
    pub worker_snapshot_days: WideNumber,
    pub incident_record_days: WideNumber,
    pub request_record_days: WideNumber,
    pub batches_at_once: WideNumber,
    pub suspected_tasks: String,
    pub lock_entries_for_other_apps: WideNumber,
    #[serde(default)]
    pub site: Option<SiteDto>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BodyScanDto {
    pub workflow_name: String,
    pub version: WideNumber,
    pub body_kind: String,
    pub step_calls: Vec<WaitTargetDto>,
    pub observed_calls: Vec<WaitTargetDto>,
    pub sent_calls: Vec<WaitTargetDto>,
    pub inline_step_tasks: Vec<String>,
    /// The site of each entry of `step_calls`; absent: none is captured.
    #[serde(default)]
    pub step_call_sites: Option<Vec<Option<SiteDto>>>,
    #[serde(default)]
    pub observed_call_sites: Option<Vec<Option<SiteDto>>>,
    #[serde(default)]
    pub sent_call_sites: Option<Vec<Option<SiteDto>>>,
    #[serde(default)]
    pub inline_step_sites: Option<Vec<Option<SiteDto>>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlueprintDto {
    pub workflow_name: String,
    pub version: WideNumber,
    /// The check input in the stored form of a value with no value codec: the
    /// header byte `0x00`, then its JSON text. The core compares it with the
    /// static input of a node, which has the same form, and reads nothing in it.
    pub check_input_utf8: String,
    pub blueprint_json: String,
    #[serde(default)]
    pub node_sites: BTreeMap<String, SiteDto>,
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
        version: WideNumber,
    },
    CheckInput {
        name: String,
        version: WideNumber,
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
    #[serde(default)]
    pub site: Option<SiteDto>,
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
    /// Where the problem is in the source of the app; absent: not captured.
    #[serde(default)]
    pub site: Option<SiteDto>,
}

/// Parse a `DefinitionsBundleDto` JSON string into core structures.
pub fn parse_definitions_bundle_json(json: &str) -> Result<ParsedDefinitionsBundle, BundleRefused> {
    let dto: DefinitionsBundleDto = serde_json::from_str(json)
        .map_err(|err| format!("invalid definitions bundle JSON: {err}"))?;
    let definitions = convert_definitions(dto.definitions)?;
    let body_scans = dto
        .body_scans
        .into_iter()
        .map(convert_body_scan)
        .collect::<Result<Vec<_>, _>>()?;
    let record_unions = dto
        .record_unions
        .into_iter()
        .map(convert_record_union)
        .collect::<Result<Vec<_>, _>>()?;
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
        body_scans,
        record_unions,
        blueprints,
        host_problems,
    })
}

fn convert_definitions(dto: DeclaredDefinitionsDto) -> Result<DeclaredDefinitions, String> {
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
    let workflow_sites = dto
        .workflow_sites
        .unwrap_or_else(|| vec![None; dto.workflows.len()]);
    if workflow_sites.len() != dto.workflows.len() {
        return Err(format!(
            "workflow_sites has {} sites for {} workflows",
            workflow_sites.len(),
            dto.workflows.len()
        ));
    }
    let workflow_signal_sites = dto.workflow_signal_sites.unwrap_or_default();
    let workflow_published_sites = dto.workflow_published_value_sites.unwrap_or_default();
    let mut workflows = Vec::with_capacity(dto.workflows.len());
    for (index, workflow) in dto.workflows.into_iter().enumerate() {
        let signal_sites = workflow_signal_sites
            .get(index)
            .cloned()
            .flatten()
            .unwrap_or_default();
        let published_sites = workflow_published_sites
            .get(index)
            .cloned()
            .flatten()
            .unwrap_or_default();
        workflows.push(convert_workflow(
            workflow,
            workflow_sites[index].clone(),
            signal_sites,
            published_sites,
        )?);
    }
    let workflow_versions = dto
        .workflow_versions
        .into_iter()
        .map(convert_workflow_version)
        .collect::<Result<Vec<_>, _>>()?;
    let code_schedules = convert_schedule_set(dto.schedule_set)?;
    let error_code_sites = convert_sites(dto.error_code_sites, dto.error_codes.len())?;
    Ok(DeclaredDefinitions {
        queues: dto
            .queues
            .into_iter()
            .map(convert_queue)
            .collect::<Result<Vec<_>, _>>()?,
        retention_classes,
        default_retention: dto.default_retention.map(convert_retention),
        error_codes: dto
            .error_codes
            .into_iter()
            .zip(error_code_sites)
            .map(|(code, site)| DeclaredErrorCode { code, site })
            .collect(),
        run_limits,
        tasks,
        workflows,
        workflow_versions,
        code_schedules,
        cluster_settings: convert_cluster_settings(dto.cluster_settings)?,
        site: convert_site(dto.site)?,
    })
}

fn convert_queue(dto: QueueDto) -> Result<DeclaredQueue, String> {
    Ok(DeclaredQueue {
        name: dto.name,
        priority: dto.priority.declared(),
        cap: match convert_cap(dto.cap) {
            DeclaredClusterCap::Unlimited => DeclaredQueueCap::Unlimited,
            DeclaredClusterCap::AtMost { limit, stripes } => {
                DeclaredQueueCap::AtMost { limit, stripes }
            }
        },
        site: convert_site(dto.site)?,
    })
}

/// The cap of the wire, in the form of the cluster cap (a queue cap has the
/// same members). Pure.
fn convert_cap(dto: CapDto) -> DeclaredClusterCap {
    match dto {
        CapDto::Unlimited => DeclaredClusterCap::Unlimited,
        CapDto::AtMost { limit, stripes } => DeclaredClusterCap::AtMost {
            limit: limit.declared(),
            stripes: match stripes {
                Some(count) => DeclaredStripes::Count(count.declared()),
                None => DeclaredStripes::Default,
            },
        },
    }
}

fn convert_retention(dto: RetentionDto) -> DeclaredRetention {
    match dto {
        RetentionDto::Forever => DeclaredRetention::Forever,
        RetentionDto::Period { days } => DeclaredRetention::Days(days.declared()),
    }
}

fn convert_retention_class(dto: RetentionClassDto) -> Result<DeclaredRetentionClass, String> {
    let family = match dto.family.as_str() {
        "TASK" => RetentionFamily::Task,
        "WORKFLOW" => RetentionFamily::Workflow,
        other => return Err(format!("unknown retention family {other:?}")),
    };
    Ok(DeclaredRetentionClass {
        family,
        retention: convert_retention(dto.retention),
        site: convert_site(dto.site)?,
    })
}

fn convert_run_limit(dto: RunLimitDto) -> Result<DeclaredRunLimit, String> {
    let when_full = match dto.when_full.as_str() {
        "WAIT" => RunLimitWhenFull::Wait,
        "REFUSE" => RunLimitWhenFull::Refuse,
        other => return Err(format!("unknown when_full {other:?}")),
    };
    let scope = parse_run_limit_scope(&dto.scope)?;
    Ok(DeclaredRunLimit {
        name: dto.name,
        initial_max_open: dto.initial_max_open.declared(),
        place_reuse: dto.place_reuse.map(convert_place_reuse).transpose()?,
        when_full,
        key_field: dto.key_field,
        scope,
        site: convert_site(dto.site)?,
    })
}

fn convert_place_reuse(dto: PlaceReuseDto) -> Result<DeclaredPlaceReuse, String> {
    let counts_from = match dto.counts_from.as_str() {
        "TAKE" => PlaceReuseStart::Take,
        "HOLDER_END" => PlaceReuseStart::HolderEnd,
        other => return Err(format!("unknown place reuse start {other:?}")),
    };
    Ok(DeclaredPlaceReuse {
        delay_micros: dto.delay_us.declared(),
        counts_from,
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

fn parse_on_stop_request(text: Option<&str>) -> Result<DeclaredOnStopRequest, String> {
    match text {
        None | Some("NOT_SET") => Ok(DeclaredOnStopRequest::NotSet),
        Some("KILL_AFTER_GRACE") => Ok(DeclaredOnStopRequest::KillAfterGrace),
        Some("LEAVE_TO_BODY") => Ok(DeclaredOnStopRequest::LeaveToBody),
        Some(other) => Err(format!("unknown on_stop_request {other:?}")),
    }
}

fn convert_task(dto: TaskDto) -> Result<DeclaredTask, String> {
    let placement = match dto.placement {
        TaskPlacementDto::Queued {
            queue_name,
            execution_mode,
            run_limit,
            cancel_grace_micros,
            on_stop_request,
            output_limit,
            retention,
        } => DeclaredTaskPlacement::Queued {
            queue_name,
            execution_mode: parse_execution_mode(&execution_mode)?,
            run_limit: convert_run_limit_binding(run_limit)?,
            cancel_grace: match cancel_grace_micros {
                Some(micros) => DeclaredCancelGrace::Microseconds(micros.declared()),
                None => DeclaredCancelGrace::NotSet,
            },
            on_stop_request: parse_on_stop_request(on_stop_request.as_deref())?,
            output_limit: match output_limit.map(|limit| *limit) {
                None => DeclaredOutputLimit::NotSet,
                Some(OutputLimitDto::AtMost { bytes }) => {
                    DeclaredOutputLimit::AtMost(bytes.declared())
                }
                Some(OutputLimitDto::Unlimited) => DeclaredOutputLimit::Unlimited,
            },
            retention: retention.map(convert_retention),
        },
        TaskPlacementDto::DatabaseStep => DeclaredTaskPlacement::DatabaseStep,
    };
    let error_code_sites = convert_sites(
        dto.declared_error_code_sites,
        dto.declared_error_codes.len(),
    )?;
    let published_sites =
        convert_sites(dto.published_value_sites, dto.published_value_names.len())?;
    Ok(DeclaredTask {
        name: dto.name,
        placement,
        timeout_micros: dto.timeout_micros.declared(),
        retry: convert_task_retry(dto.retry)?,
        declared_error_codes: dto
            .declared_error_codes
            .into_iter()
            .zip(error_code_sites)
            .map(|(code, site)| DeclaredErrorCode { code, site })
            .collect(),
        published_values: dto
            .published_value_names
            .into_iter()
            .zip(published_sites)
            .map(|(name, site)| DeclaredPublishedValue { name, site })
            .collect(),
        site: convert_site(dto.site)?,
    })
}

/// The stored step-options text that the core writes from a retry
/// declaration (the wire JSON of [`TaskRetryDto`]) and timeout, or none for
/// no retry. Pure.
pub(crate) fn stored_step_options(
    retry_json: &str,
    timeout_micros: Option<i64>,
) -> Result<Option<String>, String> {
    let dto: TaskRetryDto = serde_json::from_str(retry_json).map_err(|err| err.to_string())?;
    let retry = convert_task_retry(dto)?;
    let timeout = timeout_micros.map(perennial_core::check::DeclaredNumber::Whole);
    Ok(perennial_core::check::stored_step_options_text(
        &retry,
        timeout.as_ref(),
    ))
}

fn convert_task_retry(dto: TaskRetryDto) -> Result<DeclaredTaskRetry, String> {
    let (codes, max_attempts, jitter_percent, backoff) = match dto {
        TaskRetryDto::NotSet => return Ok(DeclaredTaskRetry::NotSet),
        TaskRetryDto::NoRetry => return Ok(DeclaredTaskRetry::NoRetry),
        TaskRetryDto::RetryOn {
            codes,
            max_attempts,
            jitter_percent,
            backoff,
        } => (codes, max_attempts, jitter_percent, backoff),
    };
    let codes = codes
        .into_iter()
        .map(convert_retry_code)
        .collect::<Result<Vec<_>, _>>()?;
    let backoff = match backoff {
        BackoffDto::Fixed { intervals_micros } => DeclaredBackoff::Fixed {
            intervals_micros: intervals_micros
                .into_iter()
                .map(WideNumber::declared)
                .collect(),
        },
        BackoffDto::Exponential {
            base_micros,
            max_delay_micros,
        } => DeclaredBackoff::Exponential {
            base_micros: base_micros.declared(),
            max_delay: match max_delay_micros {
                Some(micros) => DeclaredMaxDelayMicros::AtMost(micros.declared()),
                None => DeclaredMaxDelayMicros::NoCap,
            },
        },
    };
    Ok(DeclaredTaskRetry::RetryOn {
        codes,
        max_attempts: max_attempts.declared(),
        jitter_percent: jitter_percent.declared(),
        backoff,
    })
}

fn convert_retry_code(dto: RetryCodeDto) -> Result<RetryCodeDeclaration, String> {
    match dto {
        RetryCodeDto::BuiltIn { code } => BuiltInCode::ALL
            .iter()
            .copied()
            .find(|built_in| built_in.as_str() == code)
            .map(RetryCodeDeclaration::BuiltIn)
            .ok_or_else(|| format!("unknown BuiltInCode {code:?}")),
        RetryCodeDto::Declared { code } => Ok(RetryCodeDeclaration::Declared(code)),
    }
}

fn convert_workflow(
    dto: WorkflowDto,
    site: Option<SiteDto>,
    signal_sites: Vec<Option<SiteDto>>,
    published_sites: Vec<Option<SiteDto>>,
) -> Result<DeclaredWorkflow, String> {
    if !signal_sites.is_empty() && signal_sites.len() != dto.signals.len() {
        return Err(format!(
            "a workflow has {} signal sites for {} signals",
            signal_sites.len(),
            dto.signals.len()
        ));
    }
    let signals = dto
        .signals
        .into_iter()
        .enumerate()
        .map(|(index, signal)| {
            let aligned = signal_sites.get(index).cloned().flatten();
            Ok(DeclaredSignal {
                name: signal.name,
                buffer_limit: signal.buffer_limit.declared(),
                match_key_rule: signal.match_key_rule.rule(),
                site: convert_site(aligned.or(signal.site))?,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let published_sites = convert_sites(Some(published_sites), dto.published_value_names.len())?;
    Ok(DeclaredWorkflow {
        name: dto.name,
        form: parse_workflow_form(&dto.form)?,
        signals,
        published_values: dto
            .published_value_names
            .into_iter()
            .zip(published_sites)
            .map(|(name, site)| DeclaredPublishedValue { name, site })
            .collect(),
        site: convert_site(site.or(dto.site))?,
    })
}

fn parse_workflow_form(text: &str) -> Result<WorkflowForm, String> {
    match text {
        "GRAPH" => Ok(WorkflowForm::Graph),
        "DURABLE_FUNCTION" => Ok(WorkflowForm::DurableFunction),
        other => Err(format!("unknown workflow form {other:?}")),
    }
}

fn convert_workflow_version(dto: WorkflowVersionDto) -> Result<DeclaredWorkflowVersion, String> {
    let run_deadline = match dto.run_deadline_us {
        Some(micros) => DeclaredRunDeadline::AfterDueMicros(micros.declared()),
        None => DeclaredRunDeadline::NoDeadline,
    };
    let body = match dto.body {
        VersionBodyDto::Graph { check_input_count } => {
            DeclaredVersionBody::Graph { check_input_count }
        }
        VersionBodyDto::DurableFunction {
            max_steps_per_segment,
            observed_definitions,
            sent_definitions,
        } => DeclaredVersionBody::DurableFunction {
            segment_limit: max_steps_per_segment.declared(),
            observed_definitions: convert_wait_targets(observed_definitions),
            sent_definitions: convert_wait_targets(sent_definitions),
        },
    };
    Ok(DeclaredWorkflowVersion {
        workflow_name: dto.workflow_name,
        version: dto.version.declared(),
        wake_up_queue: dto.wake_up_queue,
        wake_up_priority: dto.wake_up_priority.map(WideNumber::declared),
        execution_mode: parse_execution_mode(&dto.execution_mode)?,
        run_limit: convert_run_limit_binding(dto.run_limit)?,
        retention: dto.retention.map(convert_retention),
        run_deadline,
        body,
        run_hooks: dto.run_hooks.into_iter().map(convert_hook_target).collect(),
        step_definitions: convert_wait_targets(dto.step_definitions),
        signals: dto.signals,
        site: convert_site(dto.site)?,
    })
}

fn convert_wait_targets(dtos: Vec<WaitTargetDto>) -> Vec<WaitTarget> {
    dtos.into_iter().map(convert_wait_target).collect()
}

fn convert_wait_target(dto: WaitTargetDto) -> WaitTarget {
    match dto {
        WaitTargetDto::Task { name } => WaitTarget::Task(name),
        WaitTargetDto::Workflow { name } => WaitTarget::Workflow(name),
    }
}

fn convert_hook_target(dto: HookTargetDto) -> DeclaredHookTarget {
    match dto {
        HookTargetDto::Task {
            task_name,
            deadline_us,
        } => DeclaredHookTarget::Task {
            task_name,
            deadline: match deadline_us {
                Some(micros) => DeclaredHookDeadline::AfterEndMicros(micros.declared()),
                None => DeclaredHookDeadline::NoDeadline,
            },
        },
        HookTargetDto::WorkflowVersion {
            workflow_name,
            version,
        } => DeclaredHookTarget::WorkflowVersion {
            workflow_name,
            version: version.declared(),
        },
    }
}

fn convert_schedule_set(dto: Option<ScheduleSetDto>) -> Result<DeclaredCodeSchedules, String> {
    let Some(set) = dto else {
        return Ok(DeclaredCodeSchedules::NoSet);
    };
    Ok(DeclaredCodeSchedules::Set(DeclaredScheduleSet {
        name: set.name,
        schedules: set
            .schedules
            .into_iter()
            .map(convert_code_schedule)
            .collect::<Result<Vec<_>, _>>()?,
        site: convert_site(set.site)?,
    }))
}

fn convert_code_schedule(dto: CodeScheduleDto) -> Result<DeclaredCodeSchedule, String> {
    let target = match dto.target {
        ScheduleTargetDto::Task {
            task_name,
            priority,
            deadline_after_us,
            retention,
        } => DeclaredScheduleTarget::Task {
            task_name,
            priority: priority.map(WideNumber::declared),
            deadline_after_micros: deadline_after_us.map(WideNumber::declared),
            retention: DeclaredTargetRetention::Resolved(convert_retention(retention)),
        },
        ScheduleTargetDto::Workflow {
            workflow_name,
            version,
            retention,
        } => DeclaredScheduleTarget::Workflow {
            workflow_name,
            version: version.declared(),
            retention: DeclaredTargetRetention::Resolved(convert_retention(retention)),
        },
    };
    Ok(DeclaredCodeSchedule {
        name: dto.name,
        target,
        pattern_text: dto.pattern_json,
        time_zone: dto.time_zone,
        catch_up: dto.catch_up.declared(),
        input: dto.input_utf8.into_bytes(),
        site: convert_site(dto.site)?,
    })
}

fn convert_record_union(dto: RecordUnionDto) -> Result<RecordUnionDeclaration, String> {
    Ok(RecordUnionDeclaration {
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
        site: convert_site(dto.site)?,
    })
}

fn convert_cluster_settings(dto: ClusterSettingsDto) -> Result<DeclaredClusterSettings, String> {
    Ok(DeclaredClusterSettings {
        stored_value_limit: convert_stored_value_limit(dto.stored_value_limit),
        cluster_cap: convert_cap(dto.cluster_cap),
        worker_snapshot_days: dto.worker_snapshot_days.declared(),
        incident_record_days: dto.incident_record_days.declared(),
        request_record_days: dto.request_record_days.declared(),
        batches_at_once: dto.batches_at_once.declared(),
        suspected_tasks: SuspectedTasks::from_text(&dto.suspected_tasks)
            .ok_or_else(|| format!("unknown suspected_tasks {:?}", dto.suspected_tasks))?,
        lock_entries_for_other_apps: dto.lock_entries_for_other_apps.declared(),
        site: convert_site(dto.site)?,
    })
}

fn convert_body_scan(dto: BodyScanDto) -> Result<DurableBodyScan, String> {
    let body_kind = match dto.body_kind.as_str() {
        "ASYNC" => BodyKind::Async,
        "BLOCKING" => BodyKind::Blocking,
        other => return Err(format!("unknown body_kind {other:?}")),
    };
    let inline_tasks = dto
        .inline_step_tasks
        .into_iter()
        .map(WaitTarget::Task)
        .collect();
    Ok(DurableBodyScan {
        workflow_name: dto.workflow_name,
        version: dto.version.declared(),
        body_kind,
        step_calls: calls_at_sites(convert_wait_targets(dto.step_calls), dto.step_call_sites)?,
        observed_calls: calls_at_sites(
            convert_wait_targets(dto.observed_calls),
            dto.observed_call_sites,
        )?,
        sent_calls: calls_at_sites(convert_wait_targets(dto.sent_calls), dto.sent_call_sites)?,
        inline_step_tasks: calls_at_sites(inline_tasks, dto.inline_step_sites)?,
    })
}

/// Each target with its site from the aligned list `sites`.
fn calls_at_sites(
    targets: Vec<WaitTarget>,
    sites: Option<Vec<Option<SiteDto>>>,
) -> Result<Vec<ScannedCall>, String> {
    let sites = convert_sites(sites, targets.len())?;
    Ok(targets
        .into_iter()
        .zip(sites)
        .map(|(target, site)| ScannedCall::new(target, site))
        .collect())
}

fn convert_blueprint(dto: BlueprintDto) -> Result<BuiltBlueprint, String> {
    let version = dto.version.declared();
    let answer = BuilderAnswer::of_data(&dto.blueprint_json).map_err(|err| {
        format!(
            "invalid GraphBlueprintData for {} v{version}: {err}",
            dto.workflow_name
        )
    })?;
    let mut node_sites = BTreeMap::new();
    for (key, site) in dto.node_sites {
        let step_seq: i32 = key
            .parse()
            .map_err(|_| format!("a node site key is not an int: {key:?}"))?;
        let _ = node_sites.insert(step_seq, convert_site(Some(site))?);
    }
    Ok(BuiltBlueprint {
        workflow_name: dto.workflow_name,
        version,
        check_input: dto.check_input_utf8.into_bytes(),
        answer,
        node_sites,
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
        CheckSubjectDto::WorkflowVersion { name, version } => CheckSubject::WorkflowVersion {
            name,
            version: version.declared(),
        },
        CheckSubjectDto::CheckInput {
            name,
            version,
            index,
        } => CheckSubject::CheckInput {
            name,
            version: version.declared(),
            index,
        },
        CheckSubjectDto::Schedule { name } => CheckSubject::Schedule { name },
        CheckSubjectDto::AppModule { name } => CheckSubject::AppModule { name },
        CheckSubjectDto::Program => CheckSubject::Program,
    };
    let site = convert_site(dto.site)?;
    Ok(ClientCheckProblem::located(
        code,
        subject,
        &dto.detail,
        site.location(),
    ))
}

#[cfg(test)]
mod tests {
    use perennial_core::check::DeclaredNumber;

    use super::*;

    const CLUSTER_SETTINGS: &str = r#"{
        "stored_value_limit": {"kind": "AT_MOST_BYTES", "bytes": 1048576}, "cluster_cap": {"kind": "UNLIMITED"},
        "worker_snapshot_days": 7, "incident_record_days": 30,
        "request_record_days": 30, "batches_at_once": 100,
        "suspected_tasks": "TEST_ALONE", "lock_entries_for_other_apps": 0
    }"#;

    fn bundle_with(queues: &str, tasks: &str, host_problems: &str) -> String {
        format!(
            r#"{{
            "definitions": {{
                "queues": [{queues}], "retention_classes": [],
                "default_retention": {{"kind": "PERIOD", "days": 7}}, "error_codes": [],
                "run_limits": [], "tasks": [{tasks}], "workflows": [],
                "workflow_versions": [], "schedule_set": null,
                "cluster_settings": {CLUSTER_SETTINGS}
            }},
            "host_problems": [{host_problems}]
        }}"#
        )
    }

    #[test]
    fn parses_empty_definitions_bundle() {
        let bundle =
            parse_definitions_bundle_json(&bundle_with("", "", "")).expect("empty bundle parses");
        assert!(bundle.definitions.tasks.is_empty());
        assert!(bundle.blueprints.is_empty());
    }

    #[test]
    fn a_number_outside_the_64_bit_range_or_with_a_fraction_reaches_the_check_as_declared() {
        let queues = r#"{"name": "q", "priority": 1.5,
            "cap": {"kind": "AT_MOST", "limit": 18446744073709552000, "stripes": null}}"#;
        let bundle = parse_definitions_bundle_json(&bundle_with(queues, "", ""))
            .expect("a wide number is a number of the declaration");
        let queue = &bundle.definitions.queues[0];
        assert_eq!(
            queue.priority,
            DeclaredNumber::NotWhole {
                text: "1.5".to_owned()
            }
        );
        assert_eq!(
            queue.cap,
            DeclaredQueueCap::AtMost {
                limit: DeclaredNumber::WholeOutside64Bits {
                    sign: perennial_core::check::DeclaredSign::Positive,
                    text: "18446744073709552000".to_owned()
                },
                stripes: DeclaredStripes::Default,
            }
        );
    }

    #[test]
    fn a_task_reaches_the_check_with_its_options_as_given() {
        let task = r#"{"name": "t",
            "placement": {"kind": "QUEUED", "queue_name": "q", "execution_mode": "SHARED_ASYNC",
                          "run_limit": null, "cancel_grace_micros": null,
                          "retention": {"kind": "PERIOD", "days": 7}},
            "timeout_micros": 1,
            "retry": {"kind": "RETRY_ON", "codes": [{"kind": "BUILT_IN", "code": "TASK_TIMEOUT"},
                                                    {"kind": "DECLARED", "code": "BUSY"}],
                      "max_attempts": 40000, "jitter_percent": 101,
                      "backoff": {"kind": "FIXED", "intervals_micros": [500000]}},
            "declared_error_codes": ["BUSY"], "published_value_names": []}"#;
        let bundle = parse_definitions_bundle_json(&bundle_with("", task, ""))
            .expect("options outside their bounds are the check's to refuse");
        let declared = &bundle.definitions.tasks[0];
        assert_eq!(declared.timeout_micros, DeclaredNumber::Whole(1));
        assert_eq!(
            declared.retry,
            DeclaredTaskRetry::RetryOn {
                codes: vec![
                    RetryCodeDeclaration::BuiltIn(BuiltInCode::TaskTimeout),
                    RetryCodeDeclaration::Declared("BUSY".to_owned()),
                ],
                max_attempts: DeclaredNumber::Whole(40_000),
                jitter_percent: DeclaredNumber::Whole(101),
                backoff: DeclaredBackoff::Fixed {
                    intervals_micros: vec![DeclaredNumber::Whole(500_000)],
                },
            }
        );
        assert_eq!(
            declared
                .declared_error_codes
                .iter()
                .map(|code| code.code.as_str())
                .collect::<Vec<_>>(),
            vec!["BUSY"]
        );
    }

    #[test]
    fn a_member_of_a_removed_form_is_a_defect_of_the_package() {
        let stale = r#"{
            "definitions": {"queues": [], "retention_classes": [],
                "default_retention": {"kind": "PERIOD", "days": 7}, "error_codes": [],
                "run_limits": [], "tasks": [], "workflows": [], "workflow_versions": [],
                "schedule_set": null, "cluster_settings": CLUSTER},
            "task_checks": []
        }"#
        .replace("CLUSTER", CLUSTER_SETTINGS);
        assert!(matches!(
            parse_definitions_bundle_json(&stale),
            Err(BundleRefused::Malformed(_))
        ));
    }

    #[test]
    fn a_core_code_sent_as_a_host_problem_is_a_defect_of_the_package() {
        let problem = r#"{"code": "NAME_INVALID", "subject": {"kind": "PROGRAM"}, "detail": "d"}"#;
        let Err(refused) = parse_definitions_bundle_json(&bundle_with("", "", problem)) else {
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
        let problem = r#"{"code": "DURABLE_BODY_READS_CLOCK", "subject": {"kind": "PROGRAM"}, "detail": "d"}"#;
        let bundle = parse_definitions_bundle_json(&bundle_with("", "", problem))
            .expect("a client check code parses");
        assert_eq!(bundle.host_problems.len(), 1);
    }
}
