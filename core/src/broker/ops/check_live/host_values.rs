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

use uuid::Uuid;

use super::{bound, LiveCheckInputs, LiveFinding};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{checkout_batch, column, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::{WaitTarget, WorkflowVersionBody};
use crate::catalog::WorkflowOrigin;
use crate::core::history::identity::fingerprint::schedule_codec_root;
use crate::core::value_codec::{
    decode_stored_bytes, value_tree_root, CodecContext, CodecRole, CodecRoot,
};
use crate::core::workflow::WorkflowVersionNumber;
use crate::db::{CorePool, ParameterType, PooledConnection, TypedStatement, WorkDeadline};
use crate::host::{StoredValueOwner, WorkflowCodeKey};
use crate::refusal::RegisteredName;
use crate::workflow_engine::durable::origin::{OriginFacts, RunLineage};
use crate::workflow_engine::graph_runtime::GraphBuilder;
use crate::workflow_engine::graph_runtime::{
    encode_graph_shape, GraphBlueprint, GraphBuildContext, GraphNodeKind, ShapeNodeMeta,
};
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};

static TASK_OUTCOME_SAMPLE: TypedStatement = TypedStatement::new(
    "check_live_task_outcome_sample",
    concat!(
        "SELECT ",
        stored_result_sample_columns!(),
        stored_result_sample_from!(),
        "JOIN horsies.horsies_task_names n ON n.task_name_id = e.task_name_id \
         WHERE n.name = $1::text AND e.outcome = 1 AND e.result IS NOT NULL \
         ORDER BY e.task_run_id DESC LIMIT $2::bigint"
    ),
    &[ParameterType::Text, ParameterType::Int8],
);

static DURABLE_STEP_OUTCOME_SAMPLE: TypedStatement = TypedStatement::new(
    "check_live_durable_step_outcome_sample",
    "SELECT r.id, r.root_workflow_run_id, o.envelope \
     FROM horsies.horsies_workflow_run_step_outcomes o \
     JOIN horsies.horsies_workflow_run_steps s \
       ON s.workflow_run_id = o.workflow_run_id AND s.step_seq = o.step_seq \
       AND s.retention_class_id = o.retention_class_id \
     JOIN horsies.horsies_task_runs t \
       ON t.id = s.task_run_id AND t.retention_class_id = s.retention_class_id \
     JOIN horsies.horsies_task_names n ON n.task_name_id = t.task_name_id \
     JOIN horsies.horsies_workflow_runs r \
       ON r.id = o.workflow_run_id AND r.retention_class_id = o.retention_class_id \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
     WHERE f.name = $1 AND v.version = $2 AND f.form = 2 \
       AND s.kind IN (1, 2, 3) AND n.name = $3 \
       AND o.outcome_kind = 1 AND o.envelope IS NOT NULL \
     ORDER BY r.id DESC LIMIT $4::bigint",
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Text,
        ParameterType::Int8,
    ],
);

static WORKFLOW_OUTCOME_SAMPLE: TypedStatement = TypedStatement::new(
    "check_live_workflow_outcome_sample",
    "SELECT r.id, r.root_workflow_run_id, r.result_or_error \
     FROM horsies.horsies_workflow_runs r \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
     WHERE f.name = $1::text AND v.version = $2::smallint AND r.state = 7 \
       AND r.result_or_error IS NOT NULL \
     ORDER BY r.id DESC LIMIT $3::bigint",
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

static DATA_SCHEDULE_INPUTS: TypedStatement = TypedStatement::new(
    "check_live_data_schedule_inputs",
    "SELECT n.name AS schedule_name, t.name AS task_name, w.name AS workflow_name, d.input \
     FROM horsies.horsies_schedule_definitions d \
     JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = d.schedule_name_id \
     LEFT JOIN horsies.horsies_task_names t ON t.task_name_id = d.task_name_id \
     LEFT JOIN horsies.horsies_workflows w ON w.workflow_id = d.workflow_id \
     WHERE d.owner = 2 \
     ORDER BY d.schedule_name_id LIMIT $1::bigint",
    &[ParameterType::Int8],
);

static PENDING_CHILD_RUNS: TypedStatement = TypedStatement::new(
    "check_live_pending_child_runs",
    "SELECT r.id, r.root_workflow_run_id, r.parent_workflow_run_id, r.origin, r.depth, \
            r.parent_step_seq, r.started_by_workflow_run_id, r.started_by_step_seq, \
            r.rerun_of_workflow_run_id, r.hook_of_workflow_run_id, r.hook_of_step_seq, \
            r.input, sn.name AS schedule_name, \
            rr.origin AS root_origin, rr.parent_workflow_run_id AS root_parent_workflow_run_id, \
            rr.parent_step_seq AS root_parent_step_seq, \
            rr.started_by_workflow_run_id AS root_started_by_workflow_run_id, \
            rr.started_by_step_seq AS root_started_by_step_seq, \
            rr.rerun_of_workflow_run_id AS root_rerun_of_workflow_run_id, \
            rr.hook_of_workflow_run_id AS root_hook_of_workflow_run_id, \
            rr.hook_of_step_seq AS root_hook_of_step_seq, \
            rsn.name AS root_schedule_name, \
            s.nodes, s.edges, s.policy \
     FROM horsies.horsies_workflow_runs r \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
     JOIN horsies.horsies_graph_shapes s ON s.shape_id = r.shape_id \
     LEFT JOIN horsies.horsies_schedule_names sn ON sn.schedule_name_id = r.schedule_name_id \
     LEFT JOIN horsies.horsies_workflow_runs rr \
       ON rr.id = r.root_workflow_run_id AND rr.retention_class_id = r.retention_class_id \
     LEFT JOIN horsies.horsies_schedule_names rsn ON rsn.schedule_name_id = rr.schedule_name_id \
     WHERE f.name = $1::text AND v.version = $2::smallint AND f.form = 1 \
       AND r.ended_at IS NULL AND r.origin <> 6 \
       AND EXISTS (SELECT 1 FROM horsies.horsies_workflow_run_steps st \
                   WHERE st.workflow_run_id = r.id AND st.kind = 4 AND st.ended_at IS NULL) \
     ORDER BY r.id DESC LIMIT $3::bigint",
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

/// The findings that need the code of the host: the stored outcomes, the
/// stored schedule inputs, and the open graph runs with a pending child.
pub(super) async fn host_findings(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &TASK_OUTCOME_SAMPLE, deadline).await?;
    let mut findings = outcome_findings(&mut conn, log, inputs, deadline).await?;
    findings.extend(schedule_input_findings(&mut conn, log, inputs, deadline).await?);
    findings.extend(pending_child_findings(&mut conn, log, inputs, deadline).await?);
    Ok(findings)
}

/// `name`, a name that this build declares, as a registered name. Pure.
///
/// Errors: the name breaks the rules of a name.
fn registered(name: &str) -> Result<RegisteredName, ContractBreach> {
    RegisteredName::new(name.to_owned()).map_err(|refused| {
        ContractBreach::does_not_decode(format!("the declared name {name:?}"), refused)
    })
}

async fn outcome_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let sample = bound(inputs.sample.values());
    let mut findings = task_outcome_findings(conn, log, inputs, sample, deadline).await?;
    findings.extend(workflow_outcome_findings(conn, log, inputs, sample, deadline).await?);
    findings.extend(durable_step_outcome_findings(conn, log, inputs, sample, deadline).await?);
    Ok(findings)
}

async fn task_outcome_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    sample: i64,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let mut findings = Vec::new();
    for task in &inputs.declared.tasks {
        let owner = StoredValueOwner::TaskOutcome(registered(&task.name)?);
        let Some(check) = inputs.host.value_type_check(&owner) else {
            continue;
        };
        let read = TASK_OUTCOME_SAMPLE
            .bind()
            .value(&task.name)
            .value(&sample)
            .finish();
        for row in &query_on(conn, log, &read, deadline).await? {
            let run_id: Uuid = column(row, &TASK_OUTCOME_SAMPLE, "task_run_id")?;
            let stored: Vec<u8> = column(row, &TASK_OUTCOME_SAMPLE, "result")?;
            let owner_root: Option<Uuid> =
                column(row, &TASK_OUTCOME_SAMPLE, "owner_root_workflow_run_id")?;
            let chain_root: Option<Uuid> =
                column(row, &TASK_OUTCOME_SAMPLE, "rerun_root_task_run_id")?;
            let codec_root = value_tree_root(owner_root, chain_root, run_id);
            let context = CodecContext::new(CodecRole::Output, codec_root);
            findings.extend(mismatch_finding(
                inputs,
                &*check,
                owner.clone(),
                run_id,
                &stored,
                &context,
            ));
        }
    }
    Ok(findings)
}

async fn workflow_outcome_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    sample: i64,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let mut findings = Vec::new();
    for version in &inputs.declared.workflow_versions {
        let Ok(number) = WorkflowVersionNumber::new(version.version) else {
            continue;
        };
        let owner = StoredValueOwner::WorkflowOutcome {
            name: registered(&version.workflow_name)?,
            version: number,
        };
        let Some(check) = inputs.host.value_type_check(&owner) else {
            continue;
        };
        let read = WORKFLOW_OUTCOME_SAMPLE
            .bind()
            .value(&version.workflow_name)
            .value(&version.version)
            .value(&sample)
            .finish();
        for row in &query_on(conn, log, &read, deadline).await? {
            let run_id: Uuid = column(row, &WORKFLOW_OUTCOME_SAMPLE, "id")?;
            let root: Uuid = column(row, &WORKFLOW_OUTCOME_SAMPLE, "root_workflow_run_id")?;
            let stored: Vec<u8> = column(row, &WORKFLOW_OUTCOME_SAMPLE, "result_or_error")?;
            let context = CodecContext::new(CodecRole::Output, CodecRoot::workflow_run(root));
            findings.extend(mismatch_finding(
                inputs,
                &*check,
                owner.clone(),
                run_id,
                &stored,
                &context,
            ));
        }
    }
    Ok(findings)
}

async fn durable_step_outcome_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    sample: i64,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let mut findings = Vec::new();
    for version in &inputs.declared.workflow_versions {
        if !matches!(version.body, WorkflowVersionBody::DurableFunction { .. }) {
            continue;
        }
        let Ok(number) = WorkflowVersionNumber::new(version.version) else {
            continue;
        };
        for target in &version.step_definitions {
            let WaitTarget::Task(step) = target else {
                continue;
            };
            let owner = StoredValueOwner::DurableStepOutcome {
                function: registered(&version.workflow_name)?,
                version: number,
                step: registered(step)?,
            };
            let Some(check) = inputs.host.value_type_check(&owner) else {
                continue;
            };
            let read = DURABLE_STEP_OUTCOME_SAMPLE
                .bind()
                .value(&version.workflow_name)
                .value(&version.version)
                .value(step)
                .value(&sample)
                .finish();
            for row in &query_on(conn, log, &read, deadline).await? {
                let run_id: Uuid = column(row, &DURABLE_STEP_OUTCOME_SAMPLE, "id")?;
                let root: Uuid = column(row, &DURABLE_STEP_OUTCOME_SAMPLE, "root_workflow_run_id")?;
                let stored: Vec<u8> = column(row, &DURABLE_STEP_OUTCOME_SAMPLE, "envelope")?;
                let context = CodecContext::new(CodecRole::Output, CodecRoot::workflow_run(root));
                findings.extend(mismatch_finding(
                    inputs,
                    &*check,
                    owner.clone(),
                    run_id,
                    &stored,
                    &context,
                ));
            }
        }
    }
    Ok(findings)
}

/// The finding for one stored outcome that the type of this build does not
/// accept. A value that cannot be decoded is the codec check's finding, not
/// this one.
fn mismatch_finding(
    inputs: &LiveCheckInputs<'_>,
    check: &dyn crate::host::StoredValueTypeCheck,
    owner: StoredValueOwner,
    run_id: Uuid,
    stored: &[u8],
    context: &CodecContext,
) -> Option<LiveFinding> {
    let plain = decode_stored_bytes(inputs.codec, stored, context).ok()?;
    let mismatch = check.check(&plain).err()?;
    Some(LiveFinding::StoredOutcomeTypeChanged {
        owner,
        run_id,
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
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let limit = bound(inputs.sample.values());
    let read = DATA_SCHEDULE_INPUTS.bind().value(&limit).finish();
    let mut findings = Vec::new();
    for row in &query_on(conn, log, &read, deadline).await? {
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
        let stored: Vec<u8> = column(row, &DATA_SCHEDULE_INPUTS, "input")?;
        let context = CodecContext::new(
            CodecRole::StoredScheduleInput,
            schedule_codec_root(&schedule),
        );
        let Ok(plain) = decode_stored_bytes(inputs.codec, &stored, &context) else {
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
    row: &crate::db::Row,
    root: Uuid,
    run_id: Uuid,
    typed_origin: &crate::workflow_engine::graph_runtime::WorkflowRunOrigin,
) -> Result<crate::workflow_engine::graph_runtime::WorkflowRunOrigin, BrokerError> {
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
    row: &crate::db::Row,
    version: &crate::broker::registries::WorkflowVersionDeclaration,
    builder: &dyn GraphBuilder,
    codec: Option<&dyn crate::core::value_codec::ValueCodec>,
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

async fn pending_child_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let sample = bound(inputs.sample.values());
    let mut findings = Vec::new();
    for version in &inputs.declared.workflow_versions {
        let Ok(number) = WorkflowVersionNumber::new(version.version) else {
            continue;
        };
        let key = WorkflowCodeKey {
            name: registered(&version.workflow_name)?,
            version: number,
        };
        let Some(builder) = inputs.host.workflows().graph_builder(&key) else {
            continue;
        };
        let read = PENDING_CHILD_RUNS
            .bind()
            .value(&version.workflow_name)
            .value(&version.version)
            .value(&sample)
            .finish();
        for row in &query_on(conn, log, &read, deadline).await? {
            if let Some((run_id, true)) =
                run_shape_changed(row, version, &*builder, inputs.codec).await?
            {
                findings.push(LiveFinding::BuilderWithPendingChildChanged {
                    workflow: version.workflow_name.clone(),
                    version: version.version,
                    workflow_run_id: run_id,
                });
            }
        }
    }
    Ok(findings)
}
