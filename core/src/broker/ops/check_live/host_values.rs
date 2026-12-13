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

use std::collections::BTreeMap;

use uuid::Uuid;

use super::{bound, LiveCheckInputs, LiveFinding};
use crate::broker::core_rows::{checkout_batch, column, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::catalog::WorkflowOrigin;
use crate::core::history::identity::fingerprint::schedule_codec_root;
use crate::core::value_codec::{decode_stored_bytes, CodecContext, CodecRole};
use crate::core::workflow::WorkflowVersionNumber;
use crate::db::{CorePool, ParameterType, PooledConnection, TypedStatement, WorkDeadline};
use crate::host::{StoredValueOwner, WorkflowCodeKey};
use crate::refusal::RegisteredName;
use crate::workflow_engine::graph_runtime::GraphBuilder;
use crate::workflow_engine::graph_runtime::{
    encode_graph_shape, GraphBlueprint, GraphBuildContext, ShapeNodeMeta,
};
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};

static TASK_OUTCOME_SAMPLE: TypedStatement = TypedStatement::new(
    "check_live_task_outcome_sample",
    "SELECT e.task_run_id, e.result \
     FROM horsies.horsies_task_run_ends e \
     JOIN horsies.horsies_task_names t ON t.task_name_id = e.task_name_id \
     WHERE t.name = $1::text AND e.outcome = 1 AND e.result IS NOT NULL \
     ORDER BY e.task_run_id DESC LIMIT $2::bigint",
    &[ParameterType::Text, ParameterType::Int8],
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

static SCHEDULE_INPUT: TypedStatement = TypedStatement::new(
    "check_live_schedule_input",
    "SELECT d.input FROM horsies.horsies_schedule_definitions d \
     JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = d.schedule_name_id \
     WHERE n.name = $1::text AND d.owner = 1",
    &[ParameterType::Text],
);

static PENDING_CHILD_RUNS: TypedStatement = TypedStatement::new(
    "check_live_pending_child_runs",
    "SELECT r.id, r.root_workflow_run_id, r.parent_workflow_run_id, r.origin, r.depth, \
            r.input, sn.name AS schedule_name, s.nodes, s.edges, s.policy \
     FROM horsies.horsies_workflow_runs r \
     JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
     JOIN horsies.horsies_graph_shapes s ON s.shape_id = r.shape_id \
     LEFT JOIN horsies.horsies_schedule_names sn ON sn.schedule_name_id = r.schedule_name_id \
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

fn registered(name: &str) -> Result<RegisteredName, BrokerError> {
    RegisteredName::new(name.to_owned()).map_err(|refused| {
        BrokerError::HistoryReadContract(format!("a declared name is refused: {refused}"))
    })
}

async fn outcome_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let sample = bound(inputs.sample.values());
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
            let context = CodecContext::new(CodecRole::Output, run_id);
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
            let context = CodecContext::new(CodecRole::Output, root);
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

async fn schedule_input_findings(
    conn: &mut PooledConnection,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let mut findings = Vec::new();
    for schedule in &inputs.declared.code_schedules {
        let owner = StoredValueOwner::ScheduleInput(registered(&schedule.name)?);
        let Some(check) = inputs.host.value_type_check(&owner) else {
            continue;
        };
        let read = SCHEDULE_INPUT.bind().value(&schedule.name).finish();
        let rows = query_on(conn, log, &read, deadline).await?;
        let Some(row) = rows.first() else {
            continue;
        };
        let stored: Vec<u8> = column(row, &SCHEDULE_INPUT, "input")?;
        let context = CodecContext::new(
            CodecRole::StoredScheduleInput,
            schedule_codec_root(&schedule.name),
        );
        let Ok(plain) = decode_stored_bytes(inputs.codec, &stored, &context) else {
            continue;
        };
        if let Err(mismatch) = check.check(&plain) {
            findings.push(LiveFinding::ScheduleStoredInputDoesNotFit {
                schedule: schedule.name.clone(),
                detail: mismatch.detail,
            });
        }
    }
    Ok(findings)
}

/// The shape of `blueprint` and the stored shape, compared without the hook
/// target ids (a registry fact that the blueprint does not hold). `true`: the
/// shapes are equal.
fn shape_equals_blueprint(
    blueprint: &GraphBlueprint,
    stored: (&[u8], &[u8], &[u8]),
) -> Result<bool, BrokerError> {
    let rebuilt = encode_graph_shape(blueprint, &BTreeMap::new())?;
    let mut nodes: Vec<ShapeNodeMeta> = serde_json::from_slice(stored.0).map_err(|cause| {
        BrokerError::HistoryReadContract(format!("a stored graph shape does not decode: {cause}"))
    })?;
    for node in &mut nodes {
        node.hook_target_ids.clear();
    }
    let stored_nodes = serde_json::to_vec(&nodes).map_err(|cause| {
        BrokerError::HistoryReadContract(format!("a stored graph shape does not encode: {cause}"))
    })?;
    Ok(rebuilt.nodes == stored_nodes && rebuilt.edges == stored.1 && rebuilt.policy == stored.2)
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
    let StoredInputForm::Value(context) = owner.input_form() else {
        return Ok(None);
    };
    let stored_input: Vec<u8> = column(row, &PENDING_CHILD_RUNS, "input")?;
    let Ok(plain) = decode_stored_bytes(codec, &stored_input, &context) else {
        return Ok(None);
    };
    let build_context = GraphBuildContext {
        workflow_run_id: run_id,
        root_workflow_run_id: root,
        parent_workflow_run_id: column(row, &PENDING_CHILD_RUNS, "parent_workflow_run_id")?,
        workflow_name: version.workflow_name.clone(),
        version: version.version,
        origin,
        root_origin: origin,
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
            !shape_equals_blueprint(&blueprint, (&nodes, &edges, &policy))?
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
