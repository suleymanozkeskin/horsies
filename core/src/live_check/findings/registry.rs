//! The checks of the live check that read the registry and the open runs:
//! dropped versions, awaited signals, referenced tasks, graph builders and run
//! limit seeds.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{
    bound, count_of, LiveFinding, TaskReference, FINDINGS_PER_CHECK_MAXIMUM, OPEN_RUN_COUNT_MAXIMUM,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, ParameterType, PooledConnection, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::declarations::{
    RunLimitScope, WorkflowForm, RESERVED_END_REQUEST_SIGNAL,
};
use perennial_core_model::core::keys::MatchKeyRule;
use perennial_core_store::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::registries::RegistrationRequest;

static DROPPED_VERSIONS: TypedStatement = TypedStatement::new(
    "check_live_dropped_versions",
    "SELECT f.name AS workflow, v.version, \
            (SELECT count(*) FROM (SELECT 1 FROM perennial.perennial_workflow_runs w \
              WHERE w.workflow_version_id = v.workflow_version_id AND w.ended_at IS NULL \
              LIMIT $3::bigint) c) AS open_runs \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows f ON f.workflow_id = v.workflow_id \
     WHERE NOT EXISTS (SELECT 1 FROM unnest($1::text[], $2::smallint[]) AS d(name, version) \
                       WHERE d.name = f.name AND d.version = v.version) \
       AND EXISTS (SELECT 1 FROM perennial.perennial_workflow_runs w \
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
            pg_catalog.count(DISTINCT ow.workflow_run_id) AS awaiting_runs \
     FROM perennial.perennial_workflow_run_open_waits ow \
     JOIN perennial.perennial_workflow_run_steps s \
       ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
     CROSS JOIN LATERAL pg_catalog.unnest(s.signal_name_ids) AS u(signal_name_id) \
     JOIN perennial.perennial_signal_names sn ON sn.signal_name_id = u.signal_name_id \
     JOIN perennial.perennial_workflows f ON f.workflow_id = sn.workflow_id \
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

/// The registered signals whose match key rule differs from the declared one.
static SIGNAL_RULES: TypedStatement = TypedStatement::new(
    "check_live_signal_match_key_rules",
    "SELECT d.workflow, d.signal, sn.match_key_rule AS stored, d.rule AS declared \
     FROM unnest($1::text[], $2::text[], $3::smallint[]) AS d(workflow, signal, rule) \
     JOIN perennial.perennial_workflows f ON f.name = d.workflow \
     JOIN perennial.perennial_signal_names sn ON sn.workflow_id = f.workflow_id AND sn.name = d.signal \
     WHERE sn.match_key_rule <> d.rule \
     ORDER BY d.workflow, d.signal \
     LIMIT $4::bigint",
    &[
        ParameterType::TextArray,
        ParameterType::TextArray,
        ParameterType::Int2Array,
        ParameterType::Int8,
    ],
);

static REFERENCED_TASKS: TypedStatement = TypedStatement::new(
    "check_live_referenced_tasks",
    concat!(
        "SELECT * FROM ( \
           SELECT tn.name AS task, f.name AS workflow, v.version, 1::smallint AS reference \
           FROM perennial.perennial_workflow_version_waits w \
           JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = w.workflow_version_id \
           JOIN perennial.perennial_workflows f ON f.workflow_id = v.workflow_id \
           JOIN perennial.perennial_task_names tn \
             ON w.target_kind = 1 AND tn.task_name_id = w.target_id \
           WHERE tn.name <> ALL ($1::text[]) AND ",
        "EXISTS (SELECT 1 FROM perennial.perennial_workflow_runs r \
                 WHERE r.workflow_version_id = v.workflow_version_id AND r.ended_at IS NULL) \
           UNION ALL \
           SELECT tn.name, f.name, v.version, 2::smallint \
           FROM perennial.perennial_workflow_versions v \
           JOIN perennial.perennial_workflows f ON f.workflow_id = v.workflow_id \
           JOIN perennial.perennial_hook_targets h \
             ON h.kind = 1 AND h.hook_target_id = ANY (v.hook_target_ids) \
           JOIN perennial.perennial_task_names tn ON tn.task_name_id = h.task_name_id \
           WHERE tn.name <> ALL ($1::text[]) AND \
                 EXISTS (SELECT 1 FROM perennial.perennial_workflow_runs r \
                         WHERE r.workflow_version_id = v.workflow_version_id \
                           AND r.ended_at IS NULL) \
         ) u ORDER BY task, workflow, version, reference LIMIT $2::bigint"
    ),
    &[ParameterType::TextArray, ParameterType::Int8],
);

static UNBUILT_GRAPHS: TypedStatement = TypedStatement::new(
    "check_live_unbuilt_graphs",
    "SELECT f.name AS workflow, v.version, \
            (SELECT count(*) FROM (SELECT 1 FROM perennial.perennial_workflow_runs w \
              WHERE w.workflow_version_id = v.workflow_version_id AND w.ended_at IS NULL \
                AND w.build_stage = 2 LIMIT $3::bigint) c) AS unbuilt_runs \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_workflows f ON f.workflow_id = v.workflow_id \
     WHERE f.form = 1 \
       AND NOT EXISTS (SELECT 1 FROM unnest($1::text[], $2::smallint[]) AS d(name, version) \
                       WHERE d.name = f.name AND d.version = v.version) \
       AND EXISTS (SELECT 1 FROM perennial.perennial_workflow_runs w \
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
     FROM perennial.perennial_run_limits l \
     JOIN unnest($1::text[], $2::integer[]) AS d(name, seed) ON d.name = l.name \
     WHERE d.seed <> l.max_open \
     ORDER BY l.name LIMIT $3::bigint",
    &[
        ParameterType::TextArray,
        ParameterType::Int4Array,
        ParameterType::Int8,
    ],
);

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
    findings.extend(changed_signal_rules(&mut conn, log, declared, deadline).await?);
    findings.extend(referenced_tasks(&mut conn, log, declared, deadline).await?);
    findings.extend(unbuilt_graphs(&mut conn, log, declared, deadline).await?);
    findings.extend(limit_seeds(&mut conn, log, declared, deadline).await?);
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
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let open_runs: i64 = column(row, &DROPPED_VERSIONS, "open_runs")?;
        findings.push(LiveFinding::VersionDroppedWithOpenRuns {
            workflow: column(row, &DROPPED_VERSIONS, "workflow")?,
            version: column(row, &DROPPED_VERSIONS, "version")?,
            open_runs: count_of(DROPPED_VERSIONS.name(), "open_runs", open_runs)?,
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
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let awaiting: i64 = column(row, &AWAITED_SIGNALS, "awaiting_runs")?;
        findings.push(LiveFinding::SignalRemovedWhileAwaited {
            workflow: column(row, &AWAITED_SIGNALS, "workflow")?,
            signal: column(row, &AWAITED_SIGNALS, "signal")?,
            awaiting_runs: count_of(AWAITED_SIGNALS.name(), "awaiting_runs", awaiting)?,
        });
    }
    Ok(findings)
}

async fn changed_signal_rules(
    conn: &mut PooledConnection,
    log: StatementLog,
    declared: &RegistrationRequest,
    deadline: WorkDeadline,
) -> Result<Vec<LiveFinding>, BrokerError> {
    let mut workflows: Vec<&str> = Vec::new();
    let mut signals: Vec<&str> = Vec::new();
    let mut rules: Vec<i16> = Vec::new();
    for workflow in &declared.workflows {
        for signal in &workflow.signals {
            workflows.push(&workflow.name);
            signals.push(&signal.name);
            rules.push(signal.match_key_rule.stored_code());
        }
    }
    let limit = bound(FINDINGS_PER_CHECK_MAXIMUM);
    let read = SIGNAL_RULES
        .bind()
        .value(&workflows)
        .value(&signals)
        .value(&rules)
        .value(&limit)
        .finish();
    let rows = read_on(conn, log, &read, deadline).await?;
    let rule_of =
        |row: &tokio_postgres::Row, name: &'static str| -> Result<MatchKeyRule, BrokerError> {
            let code: i16 = column(row, &SIGNAL_RULES, name)?;
            Ok(
                MatchKeyRule::of_stored_code(code).map_err(|reason| RowDecodeError::Shape {
                    statement: SIGNAL_RULES.name(),
                    reason,
                })?,
            )
        };
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        findings.push(LiveFinding::SignalMatchKeyRuleDiffers {
            workflow: column(row, &SIGNAL_RULES, "workflow")?,
            signal: column(row, &SIGNAL_RULES, "signal")?,
            stored: rule_of(row, "stored")?,
            declared: rule_of(row, "declared")?,
        });
    }
    Ok(findings)
}

/// The kind of reference from its stored tag (1 a wait edge, 2 a hook). Pure.
///
/// Errors: the text of the shape error for a tag that is neither.
pub(super) fn task_reference_of(tag: i16) -> Result<TaskReference, String> {
    match tag {
        1 => Ok(TaskReference::WaitEdge),
        2 => Ok(TaskReference::Hook),
        other => Err(format!(
            "a referenced task has the reference {other}, which is not 1 (wait edge) or 2 (hook)"
        )),
    }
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
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let reference: i16 = column(row, &REFERENCED_TASKS, "reference")?;
        let reference = task_reference_of(reference).map_err(|reason| RowDecodeError::Shape {
            statement: REFERENCED_TASKS.name(),
            reason,
        })?;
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
    let rows = read_on(conn, log, &read, deadline).await?;
    let mut findings = Vec::with_capacity(rows.len());
    for row in &rows {
        let unbuilt: i64 = column(row, &UNBUILT_GRAPHS, "unbuilt_runs")?;
        findings.push(LiveFinding::GraphBuilderRemoved {
            workflow: column(row, &UNBUILT_GRAPHS, "workflow")?,
            version: column(row, &UNBUILT_GRAPHS, "version")?,
            unbuilt_runs: count_of(UNBUILT_GRAPHS.name(), "unbuilt_runs", unbuilt)?,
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
    let rows = read_on(conn, log, &read, deadline).await?;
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
