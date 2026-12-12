//! The checks of the live check that read the registry and the open runs:
//! dropped versions, awaited signals, referenced tasks, graph builders, run
//! limit seeds, and the codec sample.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::{
    BindingOwner, DecodeSample, LiveFinding, TaskReference, FINDINGS_PER_CHECK_MAXIMUM,
    OPEN_RUN_COUNT_MAXIMUM,
};
use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::{
    RegistrationRequest, RunLimitScope, WorkflowForm, RESERVED_END_REQUEST_SIGNAL,
};
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, ValueCodec, ValueCodecError,
};
use crate::db::{CorePool, ParameterType, PooledConnection, TypedStatement, WorkDeadline};

static DROPPED_VERSIONS: TypedStatement = TypedStatement::new(
    "check_live_dropped_versions",
    "SELECT f.name AS workflow, v.version, \
            (SELECT count(*) FROM (SELECT 1 FROM horsies.horsies_workflow_runs w \
              WHERE w.workflow_version_id = v.workflow_version_id AND w.ended_at IS NULL \
              LIMIT $3::bigint) c) AS open_runs \
     FROM horsies.horsies_workflow_versions v \
     JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
     WHERE NOT EXISTS (SELECT 1 FROM unnest($1::text[], $2::smallint[]) AS d(name, version) \
                       WHERE d.name = f.name AND d.version = v.version) \
       AND EXISTS (SELECT 1 FROM horsies.horsies_workflow_runs w \
                   WHERE w.workflow_version_id = v.workflow_version_id AND w.ended_at IS NULL) \
     ORDER BY f.name, v.version LIMIT $4::bigint",
    &[
        ParameterType::TextArray,
        ParameterType::Int2Array,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static AWAITED_SIGNALS: TypedStatement = TypedStatement::new(
    "check_live_awaited_signals",
    "SELECT f.name AS workflow, sn.name AS signal, \
            count(DISTINCT ow.workflow_run_id) AS awaiting_runs \
     FROM horsies.horsies_workflow_run_open_waits ow \
     JOIN horsies.horsies_workflow_run_steps s \
       ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
     CROSS JOIN LATERAL unnest(s.signal_name_ids) AS u(signal_name_id) \
     JOIN horsies.horsies_signal_names sn ON sn.signal_name_id = u.signal_name_id \
     JOIN horsies.horsies_workflows f ON f.workflow_id = sn.workflow_id \
     WHERE sn.name <> $3 \
       AND NOT EXISTS (SELECT 1 FROM unnest($1::text[], $2::text[]) AS d(workflow, signal) \
                       WHERE d.workflow = f.name AND d.signal = sn.name) \
     GROUP BY f.name, sn.name \
     ORDER BY f.name, sn.name \
     LIMIT $4::bigint",
    &[
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::Text,
        ParameterType::Int8,
    ],
);

static REFERENCED_TASKS: TypedStatement = TypedStatement::new(
    "check_live_referenced_tasks",
    concat!(
        "SELECT * FROM ( \
           SELECT tn.name AS task, f.name AS workflow, v.version, 1::smallint AS reference \
           FROM horsies.horsies_workflow_version_waits w \
           JOIN horsies.horsies_workflow_versions v ON v.workflow_version_id = w.workflow_version_id \
           JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
           JOIN horsies.horsies_task_names tn \
             ON w.target_kind = 1 AND tn.task_name_id = w.target_id \
           WHERE tn.name <> ALL ($1::text[]) AND ",
        "EXISTS (SELECT 1 FROM horsies.horsies_workflow_runs r \
                 WHERE r.workflow_version_id = v.workflow_version_id AND r.ended_at IS NULL) \
           UNION ALL \
           SELECT tn.name, f.name, v.version, 2::smallint \
           FROM horsies.horsies_workflow_versions v \
           JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
           JOIN horsies.horsies_hook_targets h \
             ON h.kind = 1 AND h.hook_target_id = ANY (v.hook_target_ids) \
           JOIN horsies.horsies_task_names tn ON tn.task_name_id = h.task_name_id \
           WHERE tn.name <> ALL ($1::text[]) AND \
                 EXISTS (SELECT 1 FROM horsies.horsies_workflow_runs r \
                         WHERE r.workflow_version_id = v.workflow_version_id \
                           AND r.ended_at IS NULL) \
         ) u ORDER BY task, workflow, version, reference LIMIT $2::bigint"
    ),
    &[ParameterType::TextArray, ParameterType::Int8],
);

static UNBUILT_GRAPHS: TypedStatement = TypedStatement::new(
    "check_live_unbuilt_graphs",
    "SELECT f.name AS workflow, v.version, \
            (SELECT count(*) FROM (SELECT 1 FROM horsies.horsies_workflow_runs w \
              WHERE w.workflow_version_id = v.workflow_version_id AND w.ended_at IS NULL \
                AND w.build_stage = 2 LIMIT $3::bigint) c) AS unbuilt_runs \
     FROM horsies.horsies_workflow_versions v \
     JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
     WHERE f.form = 1 \
       AND NOT EXISTS (SELECT 1 FROM unnest($1::text[], $2::smallint[]) AS d(name, version) \
                       WHERE d.name = f.name AND d.version = v.version) \
       AND EXISTS (SELECT 1 FROM horsies.horsies_workflow_runs w \
                   WHERE w.workflow_version_id = v.workflow_version_id \
                     AND w.ended_at IS NULL AND w.build_stage = 2) \
     ORDER BY f.name, v.version LIMIT $4::bigint",
    &[
        ParameterType::TextArray,
        ParameterType::Int2Array,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static LIMIT_SEEDS: TypedStatement = TypedStatement::new(
    "check_live_limit_seeds",
    "SELECT l.name, l.max_open, d.seed \
     FROM horsies.horsies_run_limits l \
     JOIN unnest($1::text[], $2::integer[]) AS d(name, seed) ON d.name = l.name \
     WHERE d.seed <> l.max_open \
     ORDER BY l.name LIMIT $3::bigint",
    &[
        ParameterType::TextArray,
        ParameterType::Int4Array,
        ParameterType::Int8,
    ],
);

static BINDING_SCOPES: TypedStatement = TypedStatement::new(
    "check_live_binding_scopes",
    "SELECT * FROM ( \
       SELECT l.name AS limit_name, l.scope AS limit_scope, t.run_limit_scope AS binding_scope, \
              1::smallint AS owner_kind, t.name AS owner_name, 0::smallint AS owner_version \
       FROM horsies.horsies_task_names t \
       JOIN horsies.horsies_run_limits l ON l.run_limit_id = t.run_limit_id \
       WHERE t.run_limit_scope <> l.scope \
       UNION ALL \
       SELECT l.name, l.scope, v.run_limit_scope, 2::smallint, f.name, v.version \
       FROM horsies.horsies_workflow_versions v \
       JOIN horsies.horsies_workflows f ON f.workflow_id = v.workflow_id \
       JOIN horsies.horsies_run_limits l ON l.run_limit_id = v.run_limit_id \
       WHERE v.run_limit_scope <> l.scope \
     ) u ORDER BY limit_name, owner_kind, owner_name, owner_version LIMIT $1::bigint",
    &[ParameterType::Int8],
);

static RESULT_SAMPLE: TypedStatement = TypedStatement::new(
    "check_live_result_sample",
    "SELECT e.task_run_id, e.result \
     FROM horsies.horsies_task_run_ends e \
     WHERE e.result IS NOT NULL \
     ORDER BY e.task_run_id DESC \
     LIMIT $1::bigint",
    &[ParameterType::Int8],
);

fn bound(count: usize) -> i64 {
    i64::try_from(count).unwrap_or_else(|_| panic!("the bound {count} passes i64"))
}

fn count_of(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

/// The findings of the registry checks, in the order of the checks.
pub(super) async fn registry_findings(
    pool: &CorePool,
    log: StatementLog,
    declared: &RegistrationRequest,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &DROPPED_VERSIONS, deadline).await?;
    let mut findings = dropped_versions(&mut conn, log, declared, deadline).await?;
    findings.extend(awaited_signals(&mut conn, log, declared, deadline).await?);
    findings.extend(referenced_tasks(&mut conn, log, declared, deadline).await?);
    findings.extend(unbuilt_graphs(&mut conn, log, declared, deadline).await?);
    findings.extend(limit_seeds(&mut conn, log, declared, deadline).await?);
    findings.extend(binding_scopes(&mut conn, log, deadline).await?);
    Ok(findings)
}

/// The declared workflow versions as two parallel arrays.
fn declared_versions(declared: &RegistrationRequest, only_graphs: bool) -> (Vec<String>, Vec<i16>) {
    let graph_names: Vec<&str> = declared
        .workflows
        .iter()
        .filter(|workflow| workflow.form == WorkflowForm::Graph)
        .map(|workflow| workflow.name.as_str())
        .collect();
    declared
        .workflow_versions
        .iter()
        .filter(|version| !only_graphs || graph_names.contains(&version.workflow_name.as_str()))
        .map(|version| (version.workflow_name.clone(), version.version))
        .unzip()
}

async fn dropped_versions(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let (names, versions) = declared_versions(declared, false);
    let (count_bound, limit) = (
        bound(OPEN_RUN_COUNT_MAXIMUM),
        bound(FINDINGS_PER_CHECK_MAXIMUM),
    );
    let read = DROPPED_VERSIONS
        .bind()
        .value(&names)
        .value(&versions)
        .value(&count_bound)
        .value(&limit)
        .finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let open_runs: i64 = column(row, &DROPPED_VERSIONS, "open_runs")?;
        findings.push(LiveFinding::VersionDroppedWithOpenRuns {
            workflow: column(row, &DROPPED_VERSIONS, "workflow")?,
            version: column(row, &DROPPED_VERSIONS, "version")?,
            open_runs: count_of(open_runs),
        });
    }
    Ok(findings)
}

async fn awaited_signals(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let (workflows, signals): (Vec<String>, Vec<String>) = declared
        .workflows
        .iter()
        .flat_map(|workflow| {
            workflow
                .signals
                .iter()
                .map(|signal| (workflow.name.clone(), signal.name.clone()))
        })
        .unzip();
    let reserved = RESERVED_END_REQUEST_SIGNAL;
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM);
    let read = AWAITED_SIGNALS
        .bind()
        .value(&workflows)
        .value(&signals)
        .value(&reserved)
        .value(&limit)
        .finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let awaiting: i64 = column(row, &AWAITED_SIGNALS, "awaiting_runs")?;
        findings.push(LiveFinding::SignalRemovedWhileAwaited {
            workflow: column(row, &AWAITED_SIGNALS, "workflow")?,
            signal: column(row, &AWAITED_SIGNALS, "signal")?,
            awaiting_runs: count_of(awaiting),
        });
    }
    Ok(findings)
}

async fn referenced_tasks(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let tasks: Vec<String> = declared
        .tasks
        .iter()
        .map(|task| task.name.clone())
        .collect();
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM);
    let read = REFERENCED_TASKS.bind().value(&tasks).value(&limit).finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let reference: i16 = column(row, &REFERENCED_TASKS, "reference")?;
        let reference = match reference {
            1 => TaskReference::WaitEdge,
            _ => TaskReference::Hook,
        };
        findings.push(LiveFinding::TaskRemovedWhileReferenced {
            task: column(row, &REFERENCED_TASKS, "task")?,
            workflow: column(row, &REFERENCED_TASKS, "workflow")?,
            version: column(row, &REFERENCED_TASKS, "version")?,
            reference,
        });
    }
    Ok(findings)
}

async fn unbuilt_graphs(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let (names, versions) = declared_versions(declared, true);
    let (count_bound, limit) = (
        bound(OPEN_RUN_COUNT_MAXIMUM),
        bound(FINDINGS_PER_CHECK_MAXIMUM),
    );
    let read = UNBUILT_GRAPHS
        .bind()
        .value(&names)
        .value(&versions)
        .value(&count_bound)
        .value(&limit)
        .finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let unbuilt: i64 = column(row, &UNBUILT_GRAPHS, "unbuilt_runs")?;
        findings.push(LiveFinding::GraphBuilderRemoved {
            workflow: column(row, &UNBUILT_GRAPHS, "workflow")?,
            version: column(row, &UNBUILT_GRAPHS, "version")?,
            unbuilt_runs: count_of(unbuilt),
        });
    }
    Ok(findings)
}

async fn limit_seeds(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let (names, seeds): (Vec<String>, Vec<i32>) = declared
        .run_limits
        .iter()
        .map(|limit| (limit.name.clone(), limit.initial_max_open))
        .unzip();
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM);
    let read = LIMIT_SEEDS
        .bind()
        .value(&names)
        .value(&seeds)
        .value(&limit)
        .finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        findings.push(LiveFinding::RunLimitMaxOpenDiffersFromSeed {
            limit: column(row, &LIMIT_SEEDS, "name")?,
            live_max_open: column(row, &LIMIT_SEEDS, "max_open")?,
            seed_max_open: column(row, &LIMIT_SEEDS, "seed")?,
        });
    }
    Ok(findings)
}

/// The bindings whose scope differs from the scope of their limit.
async fn binding_scopes(
    conn: &mut PooledConnection,
    log: StatementLog,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM);
    let read = BINDING_SCOPES.bind().value(&limit).finish();
    let rows = query_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let owner_kind: i16 = column(row, &BINDING_SCOPES, "owner_kind")?;
        let name: String = column(row, &BINDING_SCOPES, "owner_name")?;
        let owner = match owner_kind {
            1 => BindingOwner::Task { name },
            _ => BindingOwner::WorkflowVersion {
                workflow: name,
                version: column(row, &BINDING_SCOPES, "owner_version")?,
            },
        };
        findings.push(LiveFinding::RunLimitBindingScopeDiffersFromLimit {
            limit: column(row, &BINDING_SCOPES, "limit_name")?,
            owner,
            binding_scope: scope_of(column(row, &BINDING_SCOPES, "binding_scope")?)?,
            limit_scope: scope_of(column(row, &BINDING_SCOPES, "limit_scope")?)?,
        });
    }
    Ok(findings)
}

/// The scope of a stored code, which the CHECKs of its columns keep in 1 to 3.
fn scope_of(code: i16) -> Result<RunLimitScope, BrokerError> {
    RunLimitScope::from_i16(code).map_err(|cause| {
        BrokerError::from(RowDecodeError::Shape {
            statement: BINDING_SCOPES.name(),
            reason: cause.to_string(),
        })
    })
}

/// Decodes a bounded sample of the newest stored task results with the app's
/// codec. A result whose key was erased is not a problem.
pub(super) async fn codec_findings(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    sample: DecodeSample,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &RESULT_SAMPLE, deadline).await?;
    let limit = bound(sample.values());
    let read = RESULT_SAMPLE.bind().value(&limit).finish();
    let rows = query_on(&mut conn, log, &read, deadline).await?;
    let mut findings = Vec::new();
    for row in &rows {
        let task_run_id: Uuid = column(row, &RESULT_SAMPLE, "task_run_id")?;
        let stored: Vec<u8> = column(row, &RESULT_SAMPLE, "result")?;
        let context = CodecContext::new(CodecRole::Output, task_run_id);
        match decode_stored_bytes(codec, &stored, &context) {
            Ok(_plain) => {}
            Err(ValueCodecError::Erased(_)) => {}
            Err(cause) => findings.push(LiveFinding::ValueCodecCannotDecode { task_run_id, cause }),
        }
    }
    Ok(findings)
}
