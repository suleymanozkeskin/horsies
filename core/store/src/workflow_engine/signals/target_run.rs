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

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{load_retention_classes_in, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, first_row, query_in, query_unnamed_in, read_ahead_in, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::names::FIRST_TABLE_OF_A_DROP;
use crate::workflow_engine::change_waiters::leaves::hold_leaves_in;
use perennial_core_db::db::read_ahead::AheadRead;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::refusal::RegisteredName;

static LOCK_RUN_EXCLUSIVE: TypedStatement = TypedStatement::new(
    "signals_lock_run_exclusive",
    "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static LOCK_RUNS_IN_KEY_ORDER: TypedStatement = TypedStatement::new(
    "signals_lock_runs_in_key_order",
    "WITH pairs AS MATERIALIZED ( \
         SELECT perennial.perennial_workflow_run_lock_key(u.id) AS lock_key, \
                bool_or(u.exclusive) AS exclusive \
         FROM unnest($2::uuid[], $3::boolean[]) AS u(id, exclusive) \
         GROUP BY 1 \
         ORDER BY 1 \
     ) \
     SELECT CASE \
                WHEN exclusive THEN pg_advisory_xact_lock($1, lock_key) \
                ELSE pg_advisory_xact_lock_shared($1, lock_key) \
            END \
     FROM pairs",
    &[
        ParameterType::Int4,
        ParameterType::UuidArray,
        ParameterType::BoolArray,
    ],
);

/// Arms the wake of a run ([`WakeDue`]). `$7`: whether the entry keeps the
/// time of the run's start; then `$8`, the end of an end window, or none, is
/// the one time that can come before it. An entry that keeps its time is never
/// inserted here: the answer `ARMED` then is a run with no entry of its start.
/// `$9`: the priority that the start of the run gave, or none.
static ARM_RUN_WAKE: TypedStatement = TypedStatement::new(
    "signals_arm_run_wake",
    "SELECT perennial.perennial_arm_wake_up($1, $2, r.route_id, \
         coalesce($9::smallint, v.wake_up_priority), \
         CASE WHEN $7::boolean THEN coalesce($8::timestamptz, 'infinity'::timestamptz) \
              ELSE perennial.perennial_now() END, $5, $6) AS status \
     FROM perennial.perennial_workflow_versions v \
     JOIN perennial.perennial_claim_routes r \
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
        ParameterType::Bool,
        ParameterType::Timestamptz,
        ParameterType::Int2,
    ],
);

/// Puts the waiting entry of a run on the route of version `$3` and keeps its
/// time. No row: the run has no waiting entry, and it gets none.
static REROUTE_WAITING_ENTRY: TypedStatement = TypedStatement::new(
    "signals_reroute_waiting_entry",
    "SELECT perennial.perennial_arm_wake_up($1, $2, r.route_id, \
         coalesce($5::smallint, v.wake_up_priority), q.due_at) AS status \
     FROM perennial.perennial_wake_up_queue q \
     JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = $3 \
     JOIN perennial.perennial_claim_routes r \
       ON r.kind = 2 \
      AND r.workflow_version_id = v.workflow_version_id \
      AND r.queue_id = v.wake_up_queue_id \
      AND r.execution_mode = CASE WHEN $4::smallint = 2 THEN 1::smallint ELSE v.execution_mode END \
     WHERE q.workflow_run_id = $1 AND q.state = 1",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

/// The first statement of a transaction that starts with the target's lock X.
pub(crate) fn lock_statement() -> &'static TypedStatement {
    &LOCK_RUN_EXCLUSIVE
}

/// Takes the exclusive workflow run lock X(R) of one run.
#[compiled_once]
pub async fn lock_run_exclusive_in(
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
pub enum RunLockMode {
    Shared,
    Exclusive,
}

/// Takes the workflow run locks of several runs in ascending second key, each
/// key once, in the strongest mode asked for it (two runs whose keys collide
/// share one lock). Rule 2 of the lock order: one ascending order in either
/// mode, executed in one SQL round trip.
pub async fn lock_runs_in_key_order_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    runs: &[(Uuid, RunLockMode)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    lock_runs_and_read_on_in(tx, log, runs, Vec::new(), deadline).await
}

/// As [`lock_runs_in_key_order_in`], and sends the reads `then` right behind the statement of
/// the locks, in its round trip ([`Transaction::read_ahead`]). Each read is a statement of its
/// own, so its snapshot is from after the locks came.
pub async fn lock_runs_and_read_on_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    runs: &[(Uuid, RunLockMode)],
    then: Vec<AheadRead<'_>>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if runs.is_empty() {
        return Ok(());
    }
    let mut ids = Vec::with_capacity(runs.len());
    let mut exclusives = Vec::with_capacity(runs.len());
    for &(id, mode) in runs {
        ids.push(id);
        exclusives.push(matches!(mode, RunLockMode::Exclusive));
    }
    let bound = LOCK_RUNS_IN_KEY_ORDER
        .bind()
        .value(&LOCK_NS_WORKFLOW_RUN)
        .value(&ids)
        .value(&exclusives)
        .finish();
    if !then.is_empty() {
        let group = std::iter::once(AheadRead::of(&bound)).chain(then).collect();
        read_ahead_in(tx, group, deadline).await;
    }
    let _locked_rows = query_in(tx, log, &bound, deadline).await?;
    Ok(())
}

/// The leaf tables of one workflow run's family facts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRunLeaves {
    /// The ends of the task runs of the tree: the values of the task steps.
    pub task_ends: String,
    pub run: String,
    pub steps: String,
    pub signals: String,
    pub replies: String,
    pub events: String,
    pub published: String,
    pub wake_ups: String,
}

/// The leaves of one workflow run. From here on `tx` holds its run leaf and, before it, the
/// leaf that the drop of the range takes first ([`FIRST_TABLE_OF_A_DROP`]): the drop waits
/// for `tx` while it holds no leaf, so no later read of `tx` finds a leaf gone and none
/// waits for the drop. `None`: its class is not registered or its run leaf no longer exists
/// (the range was dropped by retention).
#[compiled_once]
pub async fn workflow_run_leaves_in(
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
        task_ends: leaf("perennial_task_run_ends")?,
        run: leaf("perennial_workflow_runs")?,
        steps: leaf("perennial_workflow_run_steps")?,
        signals: leaf("perennial_workflow_run_signals")?,
        replies: leaf("perennial_workflow_run_signal_replies")?,
        events: leaf("perennial_workflow_run_events")?,
        published: leaf("perennial_workflow_run_published_values")?,
        wake_ups: leaf("perennial_workflow_run_wake_ups")?,
    };
    let in_drop_order = [leaf(FIRST_TABLE_OF_A_DROP)?, leaves.run.clone()];
    let held = hold_leaves_in(tx, log, &in_drop_order, deadline).await?;
    Ok(held.contains(&leaves.run).then_some(leaves))
}

/// Where the wake-ups of a run claim: its declared route, or its isolated route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpPlacement {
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
pub enum RunLimitHold {
    Unlimited,
    Limited {
        run_limit_id: i32,
        limit_key_digest: Uuid,
    },
}

/// Whether a run has an end request: its end window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndWindow {
    NotRequested,
    EndsAt(DateTime<Utc>),
}

/// Whether the read takes the run row lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunRowLock {
    NoRowLock,
    ForUpdate,
}

/// The facts of a target run that the signal and command paths read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetRunFacts {
    pub state: WorkflowRunState,
    /// When the run ended (`None`: it has not ended).
    pub ended_at: Option<DateTime<Utc>>,
    pub form: WorkflowForm,
    pub workflow_id: i32,
    pub workflow_name: String,
    /// The version that the run runs.
    pub workflow_version_id: i32,
    /// The version whose route wakes the run: the pending version of a move, else the current one.
    pub wake_version_id: i32,
    pub root_workflow_run_id: Uuid,
    pub placement: WakeUpPlacement,
    /// The priority that the start gave (`None`: the one of the version).
    pub start_priority: Option<i16>,
    pub run_limit: RunLimitHold,
    pub end_window: EndWindow,
    pub begin: RunBegin,
}

/// Whether a wake-up of the run began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunBegin {
    /// No wake-up began: the entry of the run holds the time of its start,
    /// the end of a start delay or the time from which its run limit place
    /// may be used.
    NotBegun,
    Begun,
}

/// Reads the facts of one run from its leaf. `None`: no row.
#[compiled_once]
pub async fn read_target_run_facts_in(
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
                w.workflow_version_id, \
                coalesce(w.pending_version_id, w.workflow_version_id) AS wake_version_id, \
                w.root_workflow_run_id, w.wake_up_placement, w.start_priority, w.run_limit_id, \
                w.limit_key_digest, w.end_window_ends_at, w.ended_at, \
                w.wake_up_generation IS NOT NULL AS began \
         FROM perennial.{} w \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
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
    row: &perennial_core_db::db::Row,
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
        workflow_version_id: row_value(row, "workflow_version_id")?,
        wake_version_id: row_value(row, "wake_version_id")?,
        root_workflow_run_id: row_value(row, "root_workflow_run_id")?,
        placement: WakeUpPlacement::from_db_code(row_value(row, "wake_up_placement")?)?,
        start_priority: row_value(row, "start_priority")?,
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
        begin: match row_value::<bool>(row, "began")? {
            true => RunBegin::Begun,
            false => RunBegin::NotBegun,
        },
    })
}

impl TargetRunFacts {
    /// The definition that the run `workflow_run_id` is a run of, as a refusal
    /// names it. Pure.
    ///
    /// Errors: the stored workflow name is no registered name.
    pub fn definition_name(&self, workflow_run_id: Uuid) -> Result<RegisteredName, ContractBreach> {
        RegisteredName::new(self.workflow_name.clone()).map_err(|cause| {
            let name = format!("the stored workflow name of workflow run {workflow_run_id}");
            ContractBreach::does_not_decode(name, cause)
        })
    }
}

fn row_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row perennial_core_db::db::Row,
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
pub enum RunWake {
    /// The run's wake-up entry is due now (inserted or pulled forward).
    Armed,
    /// No wake-up of the run began: its entry keeps the time of its start,
    /// or the end of its end window when that comes first.
    WaitsForItsStart,
    /// No wake-up may run in this state (quarantined or ended): no entry.
    NoWakeInState,
}

/// When the wake that a call arms is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WakeDue {
    Now,
    /// The entry keeps its time; the end of the end window can come first.
    AtItsStart(EndWindow),
}

impl WakeDue {
    /// What reaches a run before its start waits with it. Only an ending runs
    /// at once: its wake-up ends the run and starts nothing. Pure.
    const fn of(facts: &TargetRunFacts) -> Self {
        match (facts.begin, facts.state) {
            (RunBegin::Begun, _) | (RunBegin::NotBegun, WorkflowRunState::Ending) => Self::Now,
            (
                RunBegin::NotBegun,
                WorkflowRunState::Active
                | WorkflowRunState::Paused
                | WorkflowRunState::Quarantined
                | WorkflowRunState::QuarantinedWhileEnding
                | WorkflowRunState::QuarantinedWhilePaused
                | WorkflowRunState::Completed
                | WorkflowRunState::Failed
                | WorkflowRunState::Cancelled
                | WorkflowRunState::Expired,
            ) => Self::AtItsStart(facts.end_window),
        }
    }
}

/// Puts the waiting entry of a run on the route of its wake version; the entry
/// keeps its time. For a run that runs no wake-up ([`RunWake::NoWakeInState`]):
/// a quarantined run keeps one entry, for its deadline or its end window, and
/// has none when it has neither. The caller holds lock X of the run.
pub(crate) async fn reroute_waiting_entry_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    facts: &TargetRunFacts,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let placement = facts.placement.to_db_code();
    let statement = REROUTE_WAITING_ENTRY
        .bind()
        .value(&location.workflow_run_id)
        .value(&location.retention_class_id)
        .value(&facts.wake_version_id)
        .value(&placement)
        .value(&facts.start_priority)
        .finish();
    let _status_or_no_entry = query_in(tx, log, &statement, deadline).await?;
    Ok(())
}

/// Arms the wake of a run on the route of its wake version: an entry insert that
/// a live entry absorbs. Only the states whose wake-ups run get a wake, and a run
/// that never began keeps the time of its start ([`WakeDue`]).
///
/// Errors: a version with no wake-up route; a run that never began and has no
/// entry (its start writes one).
#[compiled_once]
pub async fn arm_run_wake_in_tx(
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
    let due = WakeDue::of(facts);
    let (keeps_its_time, window_end) = match due {
        WakeDue::Now => (false, None),
        WakeDue::AtItsStart(EndWindow::NotRequested) => (true, None),
        WakeDue::AtItsStart(EndWindow::EndsAt(at)) => (true, Some(at)),
    };
    let statement = ARM_RUN_WAKE
        .bind()
        .value(&location.workflow_run_id)
        .value(&location.retention_class_id)
        .value(&facts.wake_version_id)
        .value(&placement)
        .value(&limit_id)
        .value(&limit_key)
        .value(&keeps_its_time)
        .value(&window_end)
        .value(&facts.start_priority)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let run = location.workflow_run_id;
    let Some(row) = first_row(rows) else {
        let version = format!("version {} of workflow run {run}", facts.wake_version_id);
        return Err(ContractBreach::fact_missing(version, "wake-up route").into());
    };
    match (due, ArmAnswer::of_row(&row)?) {
        (WakeDue::AtItsStart(_), ArmAnswer::Inserted) => {
            let run = format!("workflow run {run}, which never began,");
            Err(ContractBreach::fact_missing(run, "wake-up entry of its start").into())
        }
        (
            WakeDue::AtItsStart(_),
            ArmAnswer::Moved
            | ArmAnswer::Unchanged
            | ArmAnswer::Claimed
            | ArmAnswer::WaitsForLimitPlace,
        ) => Ok(RunWake::WaitsForItsStart),
        (
            WakeDue::Now,
            ArmAnswer::Inserted
            | ArmAnswer::Moved
            | ArmAnswer::Unchanged
            | ArmAnswer::Claimed
            | ArmAnswer::WaitsForLimitPlace,
        ) => Ok(RunWake::Armed),
    }
}

/// The answer of `perennial_arm_wake_up`: what the call did to the run's entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArmAnswer {
    /// The run had no entry: one was inserted.
    Inserted,
    /// The waiting entry took an earlier time, another route or priority.
    Moved,
    /// The waiting entry was due by then on that route.
    Unchanged,
    /// A worker holds the entry; its worker gets a notice.
    Claimed,
    /// The entry waits for a limit place or for its arrival at the limit.
    WaitsForLimitPlace,
}

impl ArmAnswer {
    /// Errors: a status that the function never answers.
    fn of_row(row: &perennial_core_db::db::Row) -> Result<Self, RowDecodeError> {
        let status: String = column(row, &ARM_RUN_WAKE, "status")?;
        match status.as_str() {
            "ARMED" => Ok(Self::Inserted),
            "UPDATED" => Ok(Self::Moved),
            "ALREADY_ARMED" => Ok(Self::Unchanged),
            "ALREADY_CLAIMED" => Ok(Self::Claimed),
            "PARKED_FOR_LIMIT" => Ok(Self::WaitsForLimitPlace),
            other => Err(RowDecodeError::Shape {
                statement: ARM_RUN_WAKE.name(),
                reason: format!("unknown perennial_arm_wake_up status {other:?}"),
            }),
        }
    }
}

static WORKFLOW_FAMILY_CLASSES: TypedStatement = TypedStatement::new(
    "signals_workflow_family_classes",
    "SELECT retention_class_id FROM perennial.perennial_retention_classes WHERE family = 2 \
     ORDER BY retention_class_id",
    &[],
);

/// Finds the retention class and already-held leaves of a workflow run inside a
/// transaction: each workflow class whose leaf for this id exists is probed
/// once. `None`: no row.
#[compiled_once]
pub(crate) async fn locate_run_with_leaves_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<(WorkflowRunLocation, WorkflowRunLeaves)>, BrokerError> {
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
            "SELECT 1 AS present FROM perennial.{} WHERE id = $1 AND retention_class_id = $2",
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
            return Ok(Some((location, leaves)));
        }
    }
    Ok(None)
}

/// Finds the retention class of a workflow run inside a transaction: each
/// workflow class whose leaf for this id exists is probed once. `None`: no row.
pub async fn locate_run_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<WorkflowRunLocation>, BrokerError> {
    Ok(
        locate_run_with_leaves_in_tx(tx, log, workflow_run_id, deadline)
            .await?
            .map(|(location, _)| location),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use perennial_core_db::db::{CheckoutClass, IsolationLevel};

    /// Locking 12 workflow runs (mixed shared/exclusive and duplicate ids)
    /// executes one SQL statement instead of 1 + K statements.
    #[tokio::test]
    async fn lock_runs_in_key_order_executes_one_statement_for_many_runs() {
        let fx = TaskSendFixture::new().await;
        let deadline = fx.core.worker_parent_work_deadline();
        let mut conn = fx
            .core
            .checkout_before(CheckoutClass::Batch, deadline)
            .await
            .expect("checkout");
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("begin tx");

        let mut runs: Vec<(Uuid, RunLockMode)> = (1..=12_u128)
            .map(|n| {
                let mode = if n % 2 == 0 {
                    RunLockMode::Exclusive
                } else {
                    RunLockMode::Shared
                };
                (Uuid::from_u128(n), mode)
            })
            .collect();
        // Include a duplicate id upgraded from Shared to Exclusive.
        runs.push((Uuid::from_u128(1), RunLockMode::Exclusive));

        let capture = crate::test_support::LogCapture::new();
        let _installed = capture.set_default();
        lock_runs_in_key_order_in(&mut tx, StatementLog::Info, &runs, deadline)
            .await
            .expect("lock runs in key order");

        let sql_calls: Vec<String> = capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter_map(|event| event.field("statement").map(str::to_owned))
            .collect();
        assert_eq!(
            sql_calls,
            ["signals_lock_runs_in_key_order"],
            "locking 12 runs must send exactly one statement"
        );
        let _ = tx.rollback(deadline).await;
    }
}
