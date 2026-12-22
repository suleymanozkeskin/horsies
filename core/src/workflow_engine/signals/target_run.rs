//! The target run of a signal, a command or a change wait: its leaf names, its
//! facts read under the caller's locks, its workflow run locks, and its wake.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{load_retention_classes_in, retention_leaf_name};
use crate::broker::core_rows::{
    column, first_row, query_in, query_unnamed_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::WorkflowRunState;
use crate::core::defaults::LOCK_NS_WORKFLOW_RUN;
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::refusal::RegisteredName;

static LOCK_RUN_EXCLUSIVE: TypedStatement = TypedStatement::new(
    "signals_lock_run_exclusive",
    "SELECT pg_advisory_xact_lock($1, horsies.horsies_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOCK_KEY_EXCLUSIVE: TypedStatement = TypedStatement::new(
    "signals_lock_key_exclusive",
    "SELECT pg_advisory_xact_lock($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

static LOCK_KEY_SHARED: TypedStatement = TypedStatement::new(
    "signals_lock_key_shared",
    "SELECT pg_advisory_xact_lock_shared($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

static RUN_LOCK_KEYS: TypedStatement = TypedStatement::new(
    "signals_run_lock_keys",
    "SELECT u.id, horsies.horsies_workflow_run_lock_key(u.id) AS lock_key \
     FROM unnest($1::uuid[]) AS u(id)",
    &[ParameterType::UuidArray],
);

static LEAF_PRESENT: TypedStatement = TypedStatement::new(
    "signals_run_leaf_present",
    "SELECT to_regclass('horsies.' || $1) IS NOT NULL AS present",
    &[ParameterType::Text],
);

static ARM_RUN_WAKE: TypedStatement = TypedStatement::new(
    "signals_arm_run_wake",
    "SELECT horsies.horsies_arm_wake_up($1, $2, r.route_id, v.wake_up_priority, horsies.horsies_now(), $5, $6) \
         AS status \
     FROM horsies.horsies_workflow_versions v \
     JOIN horsies.horsies_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = v.workflow_version_id \
      AND r.queue_id = v.wake_up_queue_id \
      AND r.execution_mode = CASE WHEN $4::smallint = 2 THEN 1::smallint ELSE v.execution_mode END \
     WHERE v.workflow_version_id = $3",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Uuid,
    ],
);

/// The first statement of a transaction that starts with the target's lock X.
pub(crate) fn lock_statement() -> &'static TypedStatement {
    &LOCK_RUN_EXCLUSIVE
}

/// Takes the exclusive workflow run lock X(R) of one run.
pub(crate) async fn lock_run_exclusive_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let statement = LOCK_RUN_EXCLUSIVE
        .bind()
        .value(&LOCK_NS_WORKFLOW_RUN)
        .value(&workflow_run_id)
        .finish();
    let _locked_rows = query_in(tx, log, &statement, deadline).await?;
    Ok(())
}

/// The mode in which a transaction takes a workflow run lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum RunLockMode {
    Shared,
    Exclusive,
}

/// Takes the workflow run locks of several runs in ascending second key, each
/// key once, in the strongest mode asked for it (two runs whose keys collide
/// share one lock). Rule 2 of the lock order: one ascending order in either mode.
pub(crate) async fn lock_runs_in_key_order_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    runs: &[(Uuid, RunLockMode)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if runs.is_empty() {
        return Ok(());
    }
    let ids: Vec<Uuid> = runs.iter().map(|(id, _)| *id).collect();
    let rows = query_in(
        tx,
        log,
        &RUN_LOCK_KEYS.bind().value(&ids).finish(),
        deadline,
    )
    .await?;
    let mut key_of: BTreeMap<Uuid, i32> = BTreeMap::new();
    for row in &rows {
        key_of.insert(
            column(row, &RUN_LOCK_KEYS, "id")?,
            column(row, &RUN_LOCK_KEYS, "lock_key")?,
        );
    }
    let mut mode_by_key: BTreeMap<i32, RunLockMode> = BTreeMap::new();
    for (id, mode) in runs {
        let Some(&key) = key_of.get(id) else {
            return Err(BrokerError::HistoryReadContract(format!(
                "workflow run lock key of run {id} was not computed"
            )));
        };
        let entry = mode_by_key.entry(key).or_insert(*mode);
        *entry = (*entry).max(*mode);
    }
    for (key, mode) in mode_by_key {
        let statement = match mode {
            RunLockMode::Shared => &LOCK_KEY_SHARED,
            RunLockMode::Exclusive => &LOCK_KEY_EXCLUSIVE,
        };
        let bound = statement
            .bind()
            .value(&LOCK_NS_WORKFLOW_RUN)
            .value(&key)
            .finish();
        let _locked_rows = query_in(tx, log, &bound, deadline).await?;
    }
    Ok(())
}

/// The leaf tables of one workflow run's family facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WorkflowRunLeaves {
    pub run: String,
    pub steps: String,
    pub outcomes: String,
    pub signals: String,
    pub replies: String,
    pub events: String,
    pub published: String,
}

/// The leaves of one workflow run. `None`: its class is not registered or its
/// run leaf no longer exists (the range was dropped by retention).
pub(crate) async fn workflow_run_leaves_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<WorkflowRunLeaves>, BrokerError> {
    let class_id = location.retention_class_id;
    let classes = load_retention_classes_in(tx, log, &[class_id], deadline).await?;
    let Some(&meta) = classes.get(&class_id) else {
        return Ok(None);
    };
    let id = location.workflow_run_id;
    let leaf = |table: &str| retention_leaf_name(table, id, class_id, meta);
    let leaves = WorkflowRunLeaves {
        run: leaf("horsies_workflow_runs")?,
        steps: leaf("horsies_workflow_run_steps")?,
        outcomes: leaf("horsies_workflow_run_step_outcomes")?,
        signals: leaf("horsies_workflow_run_signals")?,
        replies: leaf("horsies_workflow_run_signal_replies")?,
        events: leaf("horsies_workflow_run_events")?,
        published: leaf("horsies_workflow_run_published_values")?,
    };
    let probe = LEAF_PRESENT.bind().value(&leaves.run).finish();
    let rows = query_in(tx, log, &probe, deadline).await?;
    let present = match first_row(rows) {
        Some(row) => column::<bool>(&row, &LEAF_PRESENT, "present")?,
        None => false,
    };
    Ok(present.then_some(leaves))
}

/// Where the wake-ups of a run claim: its declared route, or its isolated route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WakeUpPlacement {
    DeclaredRoute,
    IsolatedRoute,
}

impl WakeUpPlacement {
    const fn to_db_code(self) -> i16 {
        match self {
            Self::DeclaredRoute => 1,
            Self::IsolatedRoute => 2,
        }
    }

    fn from_db_code(code: i16) -> Result<Self, RowDecodeError> {
        match code {
            1 => Ok(Self::DeclaredRoute),
            2 => Ok(Self::IsolatedRoute),
            other => Err(RowDecodeError::Shape {
                statement: "signals_read_run_facts",
                reason: format!("unknown wake_up_placement {other}"),
            }),
        }
    }
}

/// The run limit place that a run holds, as its row records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunLimitHold {
    Unlimited,
    Limited {
        run_limit_id: i32,
        limit_key_digest: Uuid,
    },
}

/// Whether a run has an end request: its end window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndWindow {
    NotRequested,
    EndsAt(DateTime<Utc>),
}

/// Whether the read takes the run row lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunRowLock {
    NoRowLock,
    ForUpdate,
}

/// The facts of a target run that the signal and command paths read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TargetRunFacts {
    pub state: WorkflowRunState,
    /// When the run ended (`None`: it has not ended).
    pub ended_at: Option<DateTime<Utc>>,
    pub form: WorkflowForm,
    pub workflow_id: i32,
    pub workflow_name: String,
    /// The version whose route wakes the run: the pending version of a move, else the current one.
    pub wake_version_id: i32,
    pub root_workflow_run_id: Uuid,
    pub placement: WakeUpPlacement,
    pub run_limit: RunLimitHold,
    pub end_window: EndWindow,
}

/// Reads the facts of one run from its leaf. `None`: no row.
pub(crate) async fn read_target_run_facts_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    row_lock: RunRowLock,
    deadline: WorkDeadline,
) -> Result<Option<TargetRunFacts>, BrokerError> {
    let lock_clause = match row_lock {
        RunRowLock::NoRowLock => "",
        RunRowLock::ForUpdate => " FOR UPDATE OF w",
    };
    let sql = format!(
        "SELECT w.state, w.form, wv.workflow_id, wf.name AS workflow_name, \
                coalesce(w.pending_version_id, w.workflow_version_id) AS wake_version_id, \
                w.root_workflow_run_id, w.wake_up_placement, w.run_limit_id, \
                w.limit_key_digest, w.end_window_ends_at, w.ended_at \
         FROM horsies.{} w \
         JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE w.id = $1 AND w.retention_class_id = $2{lock_clause}",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "signals_read_run_facts",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await?;
    match first_row(rows) {
        Some(row) => Ok(Some(decode_target_run_facts(&row)?)),
        None => Ok(None),
    }
}

/// Decodes the facts of a target run from a row that names the columns of
/// [`read_target_run_facts_in`].
pub(crate) fn decode_target_run_facts(
    row: &crate::db::Row,
) -> Result<TargetRunFacts, RowDecodeError> {
    let state_code: i16 = row_value(row, "state")?;
    let form_code: i16 = row_value(row, "form")?;
    let limit_id: Option<i32> = row_value(row, "run_limit_id")?;
    let limit_key: Option<Uuid> = row_value(row, "limit_key_digest")?;
    let window: Option<DateTime<Utc>> = row_value(row, "end_window_ends_at")?;
    Ok(TargetRunFacts {
        state: WorkflowRunState::from_db_code(state_code)
            .ok_or_else(|| shape(format!("unknown workflow run state {state_code}")))?,
        ended_at: row_value(row, "ended_at")?,
        form: match form_code {
            1 => WorkflowForm::Graph,
            2 => WorkflowForm::DurableFunction,
            other => return Err(shape(format!("unknown workflow form {other}"))),
        },
        workflow_id: row_value(row, "workflow_id")?,
        workflow_name: row_value(row, "workflow_name")?,
        wake_version_id: row_value(row, "wake_version_id")?,
        root_workflow_run_id: row_value(row, "root_workflow_run_id")?,
        placement: WakeUpPlacement::from_db_code(row_value(row, "wake_up_placement")?)?,
        run_limit: match (limit_id, limit_key) {
            (Some(run_limit_id), Some(limit_key_digest)) => RunLimitHold::Limited {
                run_limit_id,
                limit_key_digest,
            },
            (None, None) => RunLimitHold::Unlimited,
            (Some(_), None) | (None, Some(_)) => {
                return Err(shape(
                    "run_limit_id and limit_key_digest are not paired".to_owned(),
                ))
            }
        },
        end_window: match window {
            Some(at) => EndWindow::EndsAt(at),
            None => EndWindow::NotRequested,
        },
    })
}

impl TargetRunFacts {
    /// The definition that the run `workflow_run_id` is a run of, as a refusal
    /// names it. Pure.
    ///
    /// Errors: a stored workflow name that is no registered name is a broken
    /// contract of the history read.
    pub(crate) fn definition_name(
        &self,
        workflow_run_id: Uuid,
    ) -> Result<RegisteredName, BrokerError> {
        RegisteredName::new(self.workflow_name.clone()).map_err(|cause| {
            BrokerError::HistoryReadContract(format!(
                "the stored workflow name of run {workflow_run_id} is no registered name: {cause}"
            ))
        })
    }
}

fn row_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row crate::db::Row,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: "signals_read_run_facts",
        column: name,
        cause,
    })
}

fn shape(reason: String) -> RowDecodeError {
    RowDecodeError::Shape {
        statement: "signals_read_run_facts",
        reason,
    }
}

/// Whether a wake was armed for the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunWake {
    /// The run's wake-up entry is due now (inserted or pulled forward).
    Armed,
    /// No wake-up may run in this state (quarantined or ended): no entry.
    NoWakeInState,
}

/// Arms the wake of a run on the route of its wake version: an entry insert that
/// a live entry absorbs. Only the states whose wake-ups run get a wake.
pub(crate) async fn arm_run_wake_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    facts: &TargetRunFacts,
    deadline: WorkDeadline,
) -> Result<RunWake, BrokerError> {
    match facts.state {
        WorkflowRunState::Active | WorkflowRunState::Paused | WorkflowRunState::Ending => {}
        // A quarantined run runs no wake-up until it is unblocked; an ended run
        // runs none at all.
        WorkflowRunState::Quarantined
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused
        | WorkflowRunState::Completed
        | WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired => return Ok(RunWake::NoWakeInState),
    }
    let (limit_id, limit_key) = match facts.run_limit {
        RunLimitHold::Unlimited => (None, None),
        RunLimitHold::Limited {
            run_limit_id,
            limit_key_digest,
        } => (Some(run_limit_id), Some(limit_key_digest)),
    };
    let placement = facts.placement.to_db_code();
    let statement = ARM_RUN_WAKE
        .bind()
        .value(&location.workflow_run_id)
        .value(&location.retention_class_id)
        .value(&facts.wake_version_id)
        .value(&placement)
        .value(&limit_id)
        .value(&limit_key)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    if rows.is_empty() {
        return Err(BrokerError::HistoryReadContract(format!(
            "workflow version {} of run {} has no wake-up route",
            facts.wake_version_id, location.workflow_run_id
        )));
    }
    Ok(RunWake::Armed)
}

static WORKFLOW_FAMILY_CLASSES: TypedStatement = TypedStatement::new(
    "signals_workflow_family_classes",
    "SELECT retention_class_id FROM horsies.horsies_retention_classes WHERE family = 2 \
     ORDER BY retention_class_id",
    &[],
);

/// Finds the retention class of a workflow run inside a transaction: each
/// workflow class whose leaf for this id exists is probed once. `None`: no row.
pub(crate) async fn locate_run_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<WorkflowRunLocation>, BrokerError> {
    let rows = query_in(tx, log, &WORKFLOW_FAMILY_CLASSES.bind().finish(), deadline).await?;
    for row in &rows {
        let retention_class_id: i16 = column(row, &WORKFLOW_FAMILY_CLASSES, "retention_class_id")?;
        let location = WorkflowRunLocation {
            workflow_run_id,
            retention_class_id,
        };
        let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
            continue;
        };
        let sql = format!(
            "SELECT 1 AS present FROM horsies.{} WHERE id = $1 AND retention_class_id = $2",
            leaves.run
        );
        let found = query_unnamed_in(
            tx,
            log,
            "signals_locate_run_in_leaf",
            &sql,
            &[ParameterType::Uuid, ParameterType::Int2],
            &[&workflow_run_id, &retention_class_id],
            deadline,
        )
        .await?;
        if !found.is_empty() {
            return Ok(Some(location));
        }
    }
    Ok(None)
}
