//! The checks of the live check that need the code of the host: the stored
//! values judged by the types of this build, and the stored graph shapes
//! judged by the graph builders of this build. Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use uuid::Uuid;

use super::problems::owner_subject;
use super::samples::{
    batches, read_batch, scan, short_samples, SampleIds, SampledTable, ScanBounds,
    PENDING_CHILD_RUNS,
};
use super::{bound, LiveCheckInputs, LiveFinding, ShortSample, StoredValueReader};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_durable::host::{StoredValueOwner, StoredValueTypeCheck, WorkflowCodeKey};
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::declarations::{
    TaskPlacement, WaitTarget, WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, decode_stored_bytes_borrowed, value_tree_root, CodecContext, CodecRole,
    ValueCodecError,
};
use perennial_core_model::core::workflow::WorkflowVersionNumber;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::history::identity::fingerprint::schedule_codec_root;
use perennial_core_store::workflow_engine::graph_runtime::GraphBuilder;
use perennial_core_store::workflow_engine::graph_runtime::{
    encode_graph_shape, GraphBlueprint, GraphBuildContext, GraphNodeKind, ShapeNodeMeta,
};
use perennial_core_store::workflow_engine::run_origin::{OriginFacts, RunLineage};
use perennial_core_store::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};

static DATA_SCHEDULE_INPUTS: TypedStatement = TypedStatement::new(
    "check_live_data_schedule_inputs",
    "SELECT n.name AS schedule_name, t.name AS task_name, w.name AS workflow_name, d.input \
     FROM perennial.perennial_schedule_definitions d \
     JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = d.schedule_name_id \
     LEFT JOIN perennial.perennial_task_names t ON t.task_name_id = d.task_name_id \
     LEFT JOIN perennial.perennial_workflows w ON w.workflow_id = d.workflow_id \
     WHERE d.owner = 2 \
     ORDER BY d.schedule_name_id LIMIT $1::bigint",
    &[ParameterType::Int8],
);

static TASK_NAME_IDS: TypedStatement = TypedStatement::new(
    "check_live_task_name_ids",
    "SELECT n.name, n.task_name_id FROM perennial.perennial_task_names n \
     WHERE n.name = ANY ($1::text[])",
    &[ParameterType::TextArray],
);

static VERSION_IDS: TypedStatement = TypedStatement::new(
    "check_live_version_ids",
    "SELECT f.name AS workflow, v.version, f.form, v.workflow_version_id \
     FROM unnest($1::text[], $2::smallint[]) AS d(workflow, version) \
     JOIN perennial.perennial_workflows f ON f.name = d.workflow \
     JOIN perennial.perennial_workflow_versions v \
       ON v.workflow_id = f.workflow_id AND v.version = d.version",
    &[ParameterType::TextArray, ParameterType::Int2Array],
);

/// A workflow version that the database holds.
struct StoredVersion {
    id: i32,
    /// The stored code of the form of its workflow.
    form: i16,
}

/// The declared tasks and workflow versions that the database holds. A name
/// that it does not hold has no stored row, so it has no sample.
struct StoredIds {
    tasks: BTreeMap<String, i32>,
    /// By workflow name and version.
    versions: BTreeMap<(String, i16), StoredVersion>,
}

impl StoredIds {
    async fn read(
        pool: &CorePool,
        log: StatementLog,
        inputs: &LiveCheckInputs<'_>,
    ) -> Result<Self, BrokerError> {
        let deadline = pool.caller_work_deadline();
        let mut conn = checkout_batch(pool, &TASK_NAME_IDS, deadline).await?;
        let declared = inputs.declared;
        let names: Vec<&str> = declared
            .tasks
            .iter()
            .map(|task| task.name.as_str())
            .collect();
        let read = TASK_NAME_IDS.bind().value(&names).finish();
        let mut tasks = BTreeMap::new();
        for row in &read_on(&mut conn, log, &read, deadline).await? {
            let name: String = column(row, &TASK_NAME_IDS, "name")?;
            let id: i32 = column(row, &TASK_NAME_IDS, "task_name_id")?;
            let _new = tasks.insert(name, id);
        }
        let (workflows, numbers): (Vec<&str>, Vec<i16>) = declared
            .workflow_versions
            .iter()
            .map(|version| (version.workflow_name.as_str(), version.version))
            .unzip();
        let read = VERSION_IDS
            .bind()
            .value(&workflows)
            .value(&numbers)
            .finish();
        let mut versions = BTreeMap::new();
        for row in &read_on(&mut conn, log, &read, deadline).await? {
            let workflow: String = column(row, &VERSION_IDS, "workflow")?;
            let version: i16 = column(row, &VERSION_IDS, "version")?;
            let stored = StoredVersion {
                id: column(row, &VERSION_IDS, "workflow_version_id")?,
                form: column(row, &VERSION_IDS, "form")?,
            };
            let _new = versions.insert((workflow, version), stored);
        }
        Ok(Self { tasks, versions })
    }

    fn task(&self, name: &str) -> Option<i32> {
        self.tasks.get(name).copied()
    }

    fn version(&self, version: &WorkflowVersionDeclaration) -> Option<&StoredVersion> {
        self.versions
            .get(&(version.workflow_name.clone(), version.version))
    }

    /// The id of `version`, when the stored form of its workflow is `form`.
    fn version_of_form(
        &self,
        version: &WorkflowVersionDeclaration,
        form: WorkflowForm,
    ) -> Option<i32> {
        self.version(version)
            .filter(|stored| stored.form == form.as_i16())
            .map(|stored| stored.id)
    }
}

/// What the scans of the stored values found.
#[derive(Debug, Default)]
pub(super) struct JudgedValues {
    pub(super) findings: Vec<LiveFinding>,
    /// The samples that the time bound of a scan left short.
    pub(super) short_samples: Vec<ShortSample>,
}

impl JudgedValues {
    /// Adds what a later scan found.
    fn add(&mut self, later: Self) {
        self.findings.extend(later.findings);
        self.short_samples.extend(later.short_samples);
    }
}

/// The findings of the codec: stored results of tasks that the codec of the app
/// cannot decode, among the newest results of any task. A result whose key was
/// erased is not a problem.
pub(super) async fn codec_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    bounds: ScanBounds,
) -> Result<JudgedValues, BrokerError> {
    let table = SampledTable::EveryTaskResult;
    let found = scan(
        pool,
        log,
        table,
        &[SampleIds::EVERY_ROW],
        inputs.sample,
        bounds,
        Instant::now(),
    )
    .await?;
    let mut findings = Vec::new();
    for batch in batches(&found.chosen) {
        for sampled in read_batch(pool, log, table, batch).await? {
            let value = StoredOutput::of_row(&sampled.row, table)?;
            match decode_stored_bytes_borrowed(inputs.codec, &value.stored, &value.context) {
                Ok(_plain) => {}
                Err(ValueCodecError::Erased(_)) => {}
                Err(cause) => findings.push(LiveFinding::ValueCodecCannotDecode {
                    task_run_id: value.run_id,
                    cause,
                }),
            }
        }
    }
    let owners = ["the value codec (results of any task)".to_owned()];
    Ok(JudgedValues {
        findings,
        short_samples: short_samples(table, &found, inputs.sample, bounds, &owners),
    })
}

/// The findings that need the code of the host: the stored outcomes, the
/// stored schedule inputs, and the open graph runs with a pending child. Each
/// scan has the time of `bounds`.
pub(super) async fn host_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    bounds: ScanBounds,
) -> Result<JudgedValues, BrokerError> {
    let ids = StoredIds::read(pool, log, inputs).await?;
    let mut judged = JudgedValues::default();
    for (table, samples) in [
        (SampledTable::TaskResults, task_samples(inputs, &ids)?),
        (
            SampledTable::WorkflowResults,
            workflow_samples(inputs, &ids)?,
        ),
        (SampledTable::StepOutcomes, step_samples(inputs, &ids)?),
    ] {
        judged.add(outcome_findings(pool, log, inputs, table, &samples, bounds).await?);
    }
    judged
        .findings
        .extend(schedule_input_findings(pool, log, inputs).await?);
    judged.add(pending_child_findings(pool, log, inputs, &ids, bounds).await?);
    Ok(judged)
}

/// `name`, a name that this build declares, as a registered name. Pure.
///
/// Errors: the name breaks the rules of a name.
fn registered(name: &str) -> Result<RegisteredName, ContractBreach> {
    RegisteredName::new(name.to_owned()).map_err(|refused| {
        ContractBreach::does_not_decode(format!("the declared name {name:?}"), refused)
    })
}

/// A sample of stored outcomes, and the type of this build that judges them.
struct TypedSample {
    owner: StoredValueOwner,
    check: Arc<dyn StoredValueTypeCheck>,
    ids: SampleIds,
}

impl TypedSample {
    /// The sample of `owner`. `None`: this build has no type for it.
    fn of(inputs: &LiveCheckInputs<'_>, owner: StoredValueOwner, ids: SampleIds) -> Option<Self> {
        let check = inputs.host.value_type_check(&owner)?;
        Some(Self { owner, check, ids })
    }
}

/// The samples of the results of tasks. A task of a database step has none: it
/// runs only as a step, and the end of a step holds no result.
fn task_samples(
    inputs: &LiveCheckInputs<'_>,
    ids: &StoredIds,
) -> Result<Vec<TypedSample>, BrokerError> {
    let mut samples = Vec::new();
    for task in &inputs.declared.tasks {
        match task.placement {
            TaskPlacement::Queued { .. } => {}
            TaskPlacement::DatabaseStep => continue,
        }
        let Some(task_name_id) = ids.task(&task.name) else {
            continue;
        };
        let owner = StoredValueOwner::TaskOutcome(registered(&task.name)?);
        samples.extend(TypedSample::of(
            inputs,
            owner,
            SampleIds::of_task(task_name_id),
        ));
    }
    Ok(samples)
}

fn workflow_samples(
    inputs: &LiveCheckInputs<'_>,
    ids: &StoredIds,
) -> Result<Vec<TypedSample>, BrokerError> {
    let mut samples = Vec::new();
    for version in &inputs.declared.workflow_versions {
        let number = WorkflowVersionNumber::new(version.version);
        let (Some(stored), Ok(number)) = (ids.version(version), number) else {
            continue;
        };
        let owner = StoredValueOwner::WorkflowOutcome {
            name: registered(&version.workflow_name)?,
            version: number,
        };
        samples.extend(TypedSample::of(
            inputs,
            owner,
            SampleIds::of_version(stored.id),
        ));
    }
    Ok(samples)
}

fn step_samples(
    inputs: &LiveCheckInputs<'_>,
    ids: &StoredIds,
) -> Result<Vec<TypedSample>, BrokerError> {
    let mut samples = Vec::new();
    for version in &inputs.declared.workflow_versions {
        if !matches!(version.body, WorkflowVersionBody::DurableFunction { .. }) {
            continue;
        }
        let stored = ids.version_of_form(version, WorkflowForm::DurableFunction);
        let number = WorkflowVersionNumber::new(version.version);
        let (Some(version_id), Ok(number)) = (stored, number) else {
            continue;
        };
        for target in &version.step_definitions {
            let WaitTarget::Task(step) = target else {
                continue;
            };
            let Some(task_name_id) = ids.task(step) else {
                continue;
            };
            let owner = StoredValueOwner::DurableStepOutcome {
                function: registered(&version.workflow_name)?,
                version: number,
                step: registered(step)?,
            };
            samples.extend(TypedSample::of(
                inputs,
                owner,
                SampleIds::of_step(version_id, task_name_id),
            ));
        }
    }
    Ok(samples)
}

/// The findings of the stored outcomes of `samples`, which `table` holds, in
/// the order of the samples.
async fn outcome_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    table: SampledTable,
    samples: &[TypedSample],
    bounds: ScanBounds,
) -> Result<JudgedValues, BrokerError> {
    let ids: Vec<SampleIds> = samples.iter().map(|sample| sample.ids).collect();
    let started = Instant::now();
    let found = scan(pool, log, table, &ids, inputs.sample, bounds, started).await?;
    let mut findings = Vec::new();
    for batch in batches(&found.chosen) {
        for sampled in read_batch(pool, log, table, batch).await? {
            let value = StoredOutput::of_row(&sampled.row, table)?;
            findings.extend(mismatch_finding(inputs, &samples[sampled.sample], &value));
        }
    }
    let owners: Vec<String> = samples
        .iter()
        .map(|sample| owner_subject(&sample.owner))
        .collect();
    Ok(JudgedValues {
        findings,
        short_samples: short_samples(table, &found, inputs.sample, bounds, &owners),
    })
}

/// A stored output: the result of a task run or of a workflow run, or the
/// outcome of a step.
struct StoredOutput {
    run_id: Uuid,
    reader: StoredValueReader,
    stored: Vec<u8>,
    context: CodecContext,
}

impl StoredOutput {
    /// The output that `row` of the values statement of `table` holds.
    fn of_row(row: &Row, table: SampledTable) -> Result<Self, RowDecodeError> {
        let statement = table.values();
        let run_id: Uuid = column(row, statement, "run_id")?;
        let owner_root: Option<Uuid> = column(row, statement, "owner_root_workflow_run_id")?;
        let chain_root: Option<Uuid> = column(row, statement, "rerun_root_task_run_id")?;
        let codec_root = value_tree_root(owner_root, chain_root, run_id);
        let open_run_reads_it: bool = column(row, statement, "open_run_reads_it")?;
        let reader = match open_run_reads_it {
            true => StoredValueReader::OpenRun,
            false => StoredValueReader::NoOpenRun,
        };
        Ok(Self {
            run_id,
            reader,
            stored: column(row, statement, "stored")?,
            context: CodecContext::new(CodecRole::Output, codec_root),
        })
    }
}

/// The finding for one stored outcome that the type of this build does not
/// accept. A value that cannot be decoded is the codec check's finding, not
/// this one.
fn mismatch_finding(
    inputs: &LiveCheckInputs<'_>,
    sample: &TypedSample,
    value: &StoredOutput,
) -> Option<LiveFinding> {
    let plain = decode_stored_bytes_borrowed(inputs.codec, &value.stored, &value.context).ok()?;
    let mismatch = sample.check.check(&plain).err()?;
    Some(LiveFinding::StoredOutcomeTypeChanged {
        owner: sample.owner.clone(),
        run_id: value.run_id,
        reader: value.reader,
        detail: mismatch.detail,
    })
}

/// What a data schedule starts.
enum DataScheduleTarget {
    Task(String),
    Workflow(String),
}

/// The target of the stored schedule `schedule`: its row has a task name or a
/// workflow name. Pure.
///
/// Errors: the row has both names or none, against its shape CHECK.
fn data_schedule_target(
    schedule: &str,
    task: Option<String>,
    workflow: Option<String>,
) -> Result<DataScheduleTarget, ContractBreach> {
    match (task, workflow) {
        (Some(task), None) => Ok(DataScheduleTarget::Task(task)),
        (None, Some(workflow)) => Ok(DataScheduleTarget::Workflow(workflow)),
        (task, workflow) => Err(ContractBreach::impossible(
            format!("schedule {schedule:?}"),
            format!("its target is the task {task:?} and the workflow {workflow:?}"),
        )),
    }
}

/// The owner of the input type of `target`: the task, or the newest version
/// of the workflow that this build declares. `None`: this build does not
/// declare the target (the removed task or version is another finding).
fn input_owner_of(
    target: DataScheduleTarget,
    inputs: &LiveCheckInputs<'_>,
) -> Result<Option<StoredValueOwner>, BrokerError> {
    match target {
        DataScheduleTarget::Task(name) => {
            let declared = inputs.declared.tasks.iter().any(|task| task.name == name);
            Ok(match declared {
                true => Some(StoredValueOwner::TaskInput(registered(&name)?)),
                false => None,
            })
        }
        DataScheduleTarget::Workflow(name) => {
            let newest = inputs
                .declared
                .workflow_versions
                .iter()
                .filter(|version| version.workflow_name == name)
                .map(|version| version.version)
                .max();
            let Some(version) = newest.and_then(|version| WorkflowVersionNumber::new(version).ok())
            else {
                return Ok(None);
            };
            Ok(Some(StoredValueOwner::WorkflowInput {
                name: registered(&name)?,
                version,
            }))
        }
    }
}

/// The finding for each stored input of a data schedule that the input type of
/// its target in this build does not accept. A schedule of code is not read:
/// its registration writes its input again.
async fn schedule_input_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &DATA_SCHEDULE_INPUTS, deadline).await?;
    let limit = bound(inputs.sample.values());
    let read = DATA_SCHEDULE_INPUTS.bind().value(&limit).finish();
    let mut findings = Vec::new();
    for row in &read_on(&mut conn, log, &read, deadline).await? {
        let schedule: String = column(row, &DATA_SCHEDULE_INPUTS, "schedule_name")?;
        let task: Option<String> = column(row, &DATA_SCHEDULE_INPUTS, "task_name")?;
        let workflow: Option<String> = column(row, &DATA_SCHEDULE_INPUTS, "workflow_name")?;
        let target = data_schedule_target(&schedule, task, workflow)?;
        let Some(owner) = input_owner_of(target, inputs)? else {
            continue;
        };
        let Some(check) = inputs.host.value_type_check(&owner) else {
            continue;
        };
        let stored: &[u8] = column(row, &DATA_SCHEDULE_INPUTS, "input")?;
        let context = CodecContext::new(
            CodecRole::StoredScheduleInput,
            schedule_codec_root(&schedule),
        );
        let Ok(plain) = decode_stored_bytes_borrowed(inputs.codec, stored, &context) else {
            continue;
        };
        if let Err(mismatch) = check.check(&plain) {
            findings.push(LiveFinding::ScheduleStoredInputDoesNotFit {
                schedule,
                detail: mismatch.detail,
            });
        }
    }
    Ok(findings)
}

/// The shape of `blueprint` and the stored shape of the graph run `run_id`,
/// compared without two registry facts that the blueprint does not hold: the
/// hook target ids, and the version that the build pinned into a child node
/// that names no version (the newest registered version at the build). A child
/// node that names its version compares that version. `true`: the shapes are
/// equal.
fn shape_equals_blueprint(
    run_id: Uuid,
    blueprint: &GraphBlueprint,
    stored: (&[u8], &[u8], &[u8]),
) -> Result<bool, BrokerError> {
    let shape = format!("the graph shape of workflow run {run_id}");
    let rebuilt = encode_graph_shape(blueprint, &BTreeMap::new())?;
    let mut nodes: Vec<ShapeNodeMeta> = serde_json::from_slice(stored.0)
        .map_err(|cause| ContractBreach::does_not_decode(&shape, cause))?;
    let children_with_no_version = children_with_no_version(blueprint);
    for node in &mut nodes {
        node.hook_target_ids.clear();
        match &mut node.kind {
            GraphNodeKind::ChildWorkflow(spec)
                if children_with_no_version.contains(&node.step_seq) =>
            {
                spec.version = None;
            }
            GraphNodeKind::Task(_)
            | GraphNodeKind::ChildWorkflow(_)
            | GraphNodeKind::Sleep(_)
            | GraphNodeKind::SignalWait(_)
            | GraphNodeKind::Join => {}
        }
    }
    let stored_nodes = serde_json::to_vec(&nodes)
        .map_err(|cause| ContractBreach::does_not_encode(&shape, cause))?;
    Ok(rebuilt.nodes == stored_nodes && rebuilt.edges == stored.1 && rebuilt.policy == stored.2)
}

/// The step numbers of the child nodes of `blueprint` that name no version.
fn children_with_no_version(blueprint: &GraphBlueprint) -> BTreeSet<i32> {
    blueprint
        .nodes
        .iter()
        .filter_map(|node| match &node.kind {
            GraphNodeKind::ChildWorkflow(spec) if spec.version.is_none() => Some(node.step_seq),
            GraphNodeKind::Task(_)
            | GraphNodeKind::ChildWorkflow(_)
            | GraphNodeKind::Sleep(_)
            | GraphNodeKind::SignalWait(_)
            | GraphNodeKind::Join => None,
        })
        .collect()
}

/// Resolves the typed root origin from the joined root columns of
/// `PENDING_CHILD_RUNS`.
fn root_origin_of_row(
    row: &perennial_core_db::db::Row,
    root: Uuid,
    run_id: Uuid,
    typed_origin: &perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin,
) -> Result<perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin, BrokerError> {
    if root == run_id {
        return Ok(typed_origin.clone());
    }
    let root_code: Option<i16> = column(row, &PENDING_CHILD_RUNS, "root_origin")?;
    let Some(root_code) = root_code.and_then(WorkflowOrigin::from_db_code) else {
        return Ok(typed_origin.clone());
    };
    let root_schedule: Option<String> = column(row, &PENDING_CHILD_RUNS, "root_schedule_name")?;
    let root_lineage = RunLineage {
        parent_step_seq: column(row, &PENDING_CHILD_RUNS, "root_parent_step_seq")?,
        started_by_workflow_run_id: column(
            row,
            &PENDING_CHILD_RUNS,
            "root_started_by_workflow_run_id",
        )?,
        started_by_step_seq: column(row, &PENDING_CHILD_RUNS, "root_started_by_step_seq")?,
        rerun_of_workflow_run_id: column(
            row,
            &PENDING_CHILD_RUNS,
            "root_rerun_of_workflow_run_id",
        )?,
        hook_of_workflow_run_id: column(row, &PENDING_CHILD_RUNS, "root_hook_of_workflow_run_id")?,
        hook_of_step_seq: column(row, &PENDING_CHILD_RUNS, "root_hook_of_step_seq")?,
    };
    Ok(OriginFacts {
        run: root,
        origin: root_code,
        schedule_name: root_schedule.as_deref(),
        parent_workflow_run_id: column(row, &PENDING_CHILD_RUNS, "root_parent_workflow_run_id")?,
        lineage: root_lineage,
    }
    .origin()?)
}

/// Whether the builder of this build gives another shape than the stored one
/// for one open run. `None`: the run cannot be judged (an origin that is not a
/// value input, or an input that does not decode).
async fn run_shape_changed(
    row: &perennial_core_db::db::Row,
    version: &perennial_core_model::core::declarations::WorkflowVersionDeclaration,
    builder: &dyn GraphBuilder,
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
) -> Result<Option<(Uuid, bool)>, BrokerError> {
    let run_id: Uuid = column(row, &PENDING_CHILD_RUNS, "id")?;
    let origin_code: i16 = column(row, &PENDING_CHILD_RUNS, "origin")?;
    let Some(origin) = WorkflowOrigin::from_db_code(origin_code) else {
        return Ok(None);
    };
    let root: Uuid = column(row, &PENDING_CHILD_RUNS, "root_workflow_run_id")?;
    let schedule: Option<String> = column(row, &PENDING_CHILD_RUNS, "schedule_name")?;
    let owner = StoredInputOwner {
        workflow_run_id: run_id,
        root_workflow_run_id: root,
        origin,
        segment: None,
        schedule_name: schedule.as_deref(),
    };
    let StoredInputForm::Value(context) = owner.input_form()? else {
        return Ok(None);
    };
    let stored_input: Vec<u8> = column(row, &PENDING_CHILD_RUNS, "input")?;
    let Ok(plain) = decode_stored_bytes(codec, &stored_input, &context) else {
        return Ok(None);
    };
    let parent_workflow_run_id: Option<Uuid> =
        column(row, &PENDING_CHILD_RUNS, "parent_workflow_run_id")?;
    let lineage = RunLineage::of_row(row, PENDING_CHILD_RUNS.name())?;
    let typed_origin = OriginFacts {
        run: run_id,
        origin,
        schedule_name: schedule.as_deref(),
        parent_workflow_run_id,
        lineage,
    }
    .origin()?;
    let root_origin = root_origin_of_row(row, root, run_id, &typed_origin)?;
    let build_context = GraphBuildContext {
        workflow_run_id: run_id,
        root_workflow_run_id: root,
        parent_workflow_run_id,
        workflow_name: version.workflow_name.clone(),
        version: version.version,
        origin: typed_origin,
        root_origin,
        depth: column(row, &PENDING_CHILD_RUNS, "depth")?,
        plain_input: Some(plain),
        stored_input,
    };
    let changed = match builder.build(&build_context).await {
        Err(_) => true,
        Ok(blueprint) => {
            let nodes: Vec<u8> = column(row, &PENDING_CHILD_RUNS, "nodes")?;
            let edges: Vec<u8> = column(row, &PENDING_CHILD_RUNS, "edges")?;
            let policy: Vec<u8> = column(row, &PENDING_CHILD_RUNS, "policy")?;
            !shape_equals_blueprint(run_id, &blueprint, (&nodes, &edges, &policy))?
        }
    };
    Ok(Some((run_id, changed)))
}

/// The findings of the open runs with a pending child, for each graph version
/// that this build has a builder of. The scans of the versions share the time of
/// `bounds`; each reads at least one page.
async fn pending_child_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    ids: &StoredIds,
    bounds: ScanBounds,
) -> Result<JudgedValues, BrokerError> {
    let table = SampledTable::PendingChildRuns;
    let started = Instant::now();
    let mut judged = JudgedValues::default();
    for version in &inputs.declared.workflow_versions {
        let stored = ids.version_of_form(version, WorkflowForm::Graph);
        let number = WorkflowVersionNumber::new(version.version);
        let (Some(version_id), Ok(number)) = (stored, number) else {
            continue;
        };
        let key = WorkflowCodeKey {
            name: registered(&version.workflow_name)?,
            version: number,
        };
        let Some(builder) = inputs.host.workflows().graph_builder(&key) else {
            continue;
        };
        let sample = [SampleIds::of_version(version_id)];
        let found = scan(pool, log, table, &sample, inputs.sample, bounds, started).await?;
        for batch in batches(&found.chosen) {
            for sampled in read_batch(pool, log, table, batch).await? {
                if let Some((run_id, true)) =
                    run_shape_changed(&sampled.row, version, &*builder, inputs.codec).await?
                {
                    judged
                        .findings
                        .push(LiveFinding::BuilderWithPendingChildChanged {
                            workflow: version.workflow_name.clone(),
                            version: version.version,
                            workflow_run_id: run_id,
                        });
                }
            }
        }
        let owner = [format!(
            "workflow {} version {} (runs with a pending child)",
            version.workflow_name, version.version
        )];
        judged
            .short_samples
            .extend(short_samples(table, &found, inputs.sample, bounds, &owner));
    }
    Ok(judged)
}
