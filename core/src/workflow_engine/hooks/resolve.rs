//! The subject's end that a hook run's stored reference names.
//!
//! The begin of each attempt of a hook task run, and each wake-up of a hook
//! workflow run, reads the referenced rows by primary key in the tree's range:
//! for a run end the run row; for a step end the step row, its outcome row and
//! the input of its task run or child run. Each value stays in its stored form
//! (its codec root is the tree's root). The rows exist while the hook run
//! lives: a hook run keeps its tree's range open. Reads only.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, first_row, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::RunEndKind;
use crate::core::value_codec::ValueCodec;
use crate::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::hooks::input_text::{end_hook_input_text, EndHookInputTextError};
use crate::workflow_engine::hooks::model::HookSubject;
use crate::workflow_engine::hooks::reference::EndHookReference;
use crate::workflow_engine::signals::{workflow_run_leaves_in, WorkflowRunLeaves};

static RESOLVE_CHECKOUT: TypedStatement =
    TypedStatement::new("end_hooks_resolve_checkout", "SELECT 1", &[]);

/// Whether the run had an end request: the end window that it set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedEndRequest {
    NotRequested,
    WindowEndsAt(DateTime<Utc>),
}

/// The end of a run, as a run hook receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRunEnd {
    pub run: WorkflowRunLocation,
    pub root_workflow_run_id: Uuid,
    pub workflow_version_id: i32,
    /// The name of the run's workflow.
    pub workflow_name: String,
    /// The number of the run's version.
    pub workflow_version: i16,
    /// The run's input, stored form.
    pub stored_input: Vec<u8>,
    pub end: RunEndKind,
    /// The result of a completed run or the error of a failed one, stored form.
    pub stored_result_or_error: Option<Vec<u8>>,
    pub ended_at: DateTime<Utc>,
    pub end_request: ResolvedEndRequest,
}

/// The work of a step: a task run or a child workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedStepWork {
    TaskRun(Uuid),
    ChildRun(Uuid),
}

/// The recorded outcome of a step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedStepOutcome {
    Succeeded {
        stored_envelope: Option<Vec<u8>>,
    },
    Failed {
        error_code_id: i32,
        stored_envelope: Option<Vec<u8>>,
    },
    /// The step ended with no outcome row: cancelled, or a child left running.
    NoOutcomeRow,
}

/// How a step with work ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedStepState {
    Succeeded,
    Failed,
    Cancelled,
    /// A child step whose child run was left running at the parent's end.
    Released,
}

/// The end of a step, as a step hook receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedStepEnd {
    pub run: WorkflowRunLocation,
    /// The root of the run's tree: the codec root of every value here.
    pub root_workflow_run_id: Uuid,
    pub step_seq: i32,
    pub step_state: ResolvedStepState,
    pub work: ResolvedStepWork,
    /// The input of the step's task run or child run, stored form.
    pub stored_input: Vec<u8>,
    pub outcome: ResolvedStepOutcome,
}

/// The input of a hook run, resolved from its reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedEndHookInput {
    Run(ResolvedRunEnd),
    Step(ResolvedStepEnd),
}

/// A reference that does not resolve.
#[derive(Debug, thiserror::Error)]
pub enum ResolveEndHookInputError {
    /// A statement failed; nothing was read.
    #[error(transparent)]
    Database(#[from] BrokerError),
    /// A referenced row is missing or has not ended: the reference names no
    /// ended subject.
    #[error("end hook reference {reference:?}: {cause}")]
    SubjectNotResolvable {
        reference: EndHookReference,
        cause: String,
    },
}

/// Resolves `reference` in one snapshot.
pub async fn resolve_end_hook_input(
    pool: &CorePool,
    log: StatementLog,
    reference: EndHookReference,
) -> Result<ResolvedEndHookInput, ResolveEndHookInputError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &RESOLVE_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let resolved = resolve_end_hook_input_in(&mut tx, log, reference, deadline).await;
    roll_back(tx, deadline).await?;
    resolved
}

/// Resolves `reference` in `tx`.
pub(crate) async fn resolve_end_hook_input_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    reference: EndHookReference,
    deadline: WorkDeadline,
) -> Result<ResolvedEndHookInput, ResolveEndHookInputError> {
    let not_resolvable = |cause: &str| ResolveEndHookInputError::SubjectNotResolvable {
        reference,
        cause: cause.to_owned(),
    };
    let Some(leaves) = workflow_run_leaves_in(tx, log, reference.owner, deadline).await? else {
        return Err(not_resolvable("the owner run's leaf does not exist"));
    };
    match reference.subject {
        HookSubject::RunEnd => {
            let run = read_run_end_in(tx, log, &leaves, reference.owner, deadline).await?;
            run.map(ResolvedEndHookInput::Run)
                .ok_or_else(|| not_resolvable("the run has no ended row"))
        }
        HookSubject::StepEnd { step_seq } => {
            let step =
                read_step_end_in(tx, log, &leaves, reference.owner, step_seq, deadline).await?;
            step.map(ResolvedEndHookInput::Step)
                .ok_or_else(|| not_resolvable("the step has no ended row with work"))
        }
    }
}

/// The input text of a hook run whose stored input is `stored_reference`, in
/// one snapshot of its own (see [`resolve_end_hook_input_text_in`]).
pub(crate) async fn resolve_end_hook_input_text(
    pool: &CorePool,
    log: StatementLog,
    stored_reference: &[u8],
    codec: Option<&dyn ValueCodec>,
) -> Result<Result<Vec<u8>, EndHookInputTextError>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &RESOLVE_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let text =
        resolve_end_hook_input_text_in(&mut tx, log, stored_reference, codec, deadline).await;
    roll_back(tx, deadline).await?;
    text
}

/// The input text of a hook run (origin 5 or 6) whose stored input is
/// `stored_reference`, read in `tx`. Reads only.
///
/// The engine writes the reference, and a live hook run keeps its tree's
/// range open, so the subject's rows are there: a reference that does not
/// decode or does not resolve fails loud. A rerun source reads its own row in
/// the same range, so the same holds for it. Errors: a failed statement
/// (outer); a value that the codec cannot decode or erased (inner).
pub(crate) async fn resolve_end_hook_input_text_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    stored_reference: &[u8],
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<Result<Vec<u8>, EndHookInputTextError>, BrokerError> {
    let reference = EndHookReference::decode(stored_reference).unwrap_or_else(|cause| {
        panic!("the stored input of a hook run is no end hook reference: {cause}")
    });
    match resolve_end_hook_input_in(tx, log, reference, deadline).await {
        Ok(resolved) => Ok(end_hook_input_text(&resolved, codec)),
        Err(ResolveEndHookInputError::Database(cause)) => Err(cause),
        Err(unresolved @ ResolveEndHookInputError::SubjectNotResolvable { .. }) => {
            panic!("a live hook run's subject does not resolve: {unresolved}")
        }
    }
}

/// One column of a row of the resolve: each statement names its type.
fn get<'row, T: tokio_postgres::types::FromSql<'row>>(row: &'row Row, name: &'static str) -> T {
    row.try_get(name)
        .unwrap_or_else(|cause| panic!("end hook resolve: column {name}: {cause}"))
}

async fn read_run_end_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<ResolvedRunEnd>, BrokerError> {
    let sql = format!(
        "SELECT r.root_workflow_run_id, r.workflow_version_id, wf.name AS workflow_name, \
                wv.version AS workflow_version, r.input, r.state, r.result_or_error, \
                r.ended_at, r.end_window_ends_at \
         FROM {} r \
         JOIN horsies_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
         JOIN horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
         WHERE r.id = $1 AND r.retention_class_id = $2 AND r.ended_at IS NOT NULL",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "end_hooks_resolve_run_end",
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let state: i16 = get(&row, "state");
    let end = match state {
        7 => RunEndKind::Completed,
        8 => RunEndKind::Failed,
        9 => RunEndKind::Cancelled,
        10 => RunEndKind::DeadlinePassed,
        other => panic!(
            "end hook resolve: run {} has ended_at set in state {other}, outside its CHECK",
            run.workflow_run_id
        ),
    };
    let window: Option<DateTime<Utc>> = get(&row, "end_window_ends_at");
    Ok(Some(ResolvedRunEnd {
        run,
        root_workflow_run_id: get(&row, "root_workflow_run_id"),
        workflow_version_id: get(&row, "workflow_version_id"),
        workflow_name: get(&row, "workflow_name"),
        workflow_version: get(&row, "workflow_version"),
        stored_input: get(&row, "input"),
        end,
        stored_result_or_error: get(&row, "result_or_error"),
        ended_at: get(&row, "ended_at"),
        end_request: window.map_or(
            ResolvedEndRequest::NotRequested,
            ResolvedEndRequest::WindowEndsAt,
        ),
    }))
}

async fn read_step_end_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<Option<ResolvedStepEnd>, BrokerError> {
    let sql = format!(
        "SELECT s.state, s.task_run_id, s.child_workflow_run_id, o.outcome_kind, o.error_code_id, \
                o.envelope, coalesce(t.input, c.input) AS work_input, \
                (SELECT r.root_workflow_run_id FROM {runs} r \
                  WHERE r.id = s.workflow_run_id AND r.retention_class_id = s.retention_class_id) \
                  AS root_workflow_run_id \
         FROM {steps} s \
         LEFT JOIN {outcomes} o \
           ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
          AND o.retention_class_id = s.retention_class_id \
         LEFT JOIN horsies_task_runs t \
           ON t.id = s.task_run_id AND t.retention_class_id = s.retention_class_id \
         LEFT JOIN {runs} c \
           ON c.id = s.child_workflow_run_id AND c.retention_class_id = s.retention_class_id \
         WHERE s.workflow_run_id = $1 AND s.step_seq = $2 AND s.retention_class_id = $3 \
           AND s.state IN (4, 5, 7, 8) AND s.kind IN (1, 2, 3, 4)",
        steps = leaves.steps,
        outcomes = leaves.outcomes,
        runs = leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        "end_hooks_resolve_step_end",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[&run.workflow_run_id, &step_seq, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let task_run: Option<Uuid> = get(&row, "task_run_id");
    let child_run: Option<Uuid> = get(&row, "child_workflow_run_id");
    let work = match (task_run, child_run) {
        (Some(id), None) => ResolvedStepWork::TaskRun(id),
        (None, Some(id)) => ResolvedStepWork::ChildRun(id),
        (None, None) | (Some(_), Some(_)) => return Ok(None),
    };
    let Some(stored_input) = get::<Option<Vec<u8>>>(&row, "work_input") else {
        return Ok(None);
    };
    let Some(root_workflow_run_id) = get::<Option<Uuid>>(&row, "root_workflow_run_id") else {
        panic!(
            "end hook resolve: step {step_seq} of run {} has a step row and no run row",
            run.workflow_run_id
        );
    };
    Ok(Some(ResolvedStepEnd {
        run,
        root_workflow_run_id,
        step_seq,
        step_state: decode_step_state(get(&row, "state")),
        work,
        stored_input,
        outcome: decode_outcome(&row),
    }))
}

/// The end state of a step row that the read selected by its ended states.
fn decode_step_state(stored: i16) -> ResolvedStepState {
    match stored {
        4 => ResolvedStepState::Succeeded,
        5 => ResolvedStepState::Failed,
        7 => ResolvedStepState::Cancelled,
        8 => ResolvedStepState::Released,
        other => panic!("end hook resolve: step state {other}, which the read does not select"),
    }
}

/// The outcome row of a step: its CHECK ties the error code to a failed kind.
fn decode_outcome(row: &Row) -> ResolvedStepOutcome {
    let kind: Option<i16> = get(row, "outcome_kind");
    let code: Option<i32> = get(row, "error_code_id");
    let stored_envelope: Option<Vec<u8>> = get(row, "envelope");
    match (kind, code) {
        (None, None) => ResolvedStepOutcome::NoOutcomeRow,
        (Some(1), None) => ResolvedStepOutcome::Succeeded { stored_envelope },
        (Some(2), Some(error_code_id)) => ResolvedStepOutcome::Failed {
            error_code_id,
            stored_envelope,
        },
        (found_kind, found_code) => panic!(
            "end hook resolve: outcome kind {found_kind:?} with error code {found_code:?}, outside \
             its CHECK"
        ),
    }
}
