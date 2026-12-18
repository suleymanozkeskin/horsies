//! The subject's end that a hook run's stored reference names.
//!
//! The begin of each attempt of a hook task run, and each wake-up of a hook
//! workflow run, reads the referenced rows by primary key in the tree's range,
//! in one snapshot: for a run end the run row and its ending event; for a step
//! end the step row, its outcome row, the input of its task run or child run,
//! and for a task step its task run end and the count of its superseded
//! attempts, for a child step the child run row and its ending event. Each
//! value stays in its stored form (its codec root is the tree's root). The
//! rows exist while the hook run lives: a hook run keeps its tree's range
//! open. Reads only.
//!
//! A run end whose run is itself a hook workflow run stores no input value:
//! its input is the end that its own reference names, resolved the same way
//! in the same snapshot, down to a subject whose input is a value. Each such
//! subject is one level shallower in the same tree, so the chain has at most
//! [`HOOK_SUBJECT_CHAIN_MAXIMUM`] levels; a longer one is a defect.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    checkout_batch, first_row, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::ops::list_runs::RunForm;
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{AttemptEndedBy, RunEndKind, WorkflowOrigin, WorkflowRunState};
use crate::core::defaults::WORKFLOW_TREE_DEPTH_MAXIMUM;
use crate::core::value_codec::{CodecContext, ValueCodec};
use crate::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use crate::workflow_engine::hooks::end_cause::{
    read_run_ending_event_in, run_end_cause, task_run_end_cause, ResolvedEndCause,
    ResolvedStepEndCause,
};
use crate::workflow_engine::hooks::input_text::{end_hook_input_text, EndHookInputTextError};
use crate::workflow_engine::hooks::model::HookSubject;
use crate::workflow_engine::hooks::reference::EndHookReference;
use crate::workflow_engine::signals::{workflow_run_leaves_in, WorkflowRunLeaves};
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};

static RESOLVE_CHECKOUT: TypedStatement =
    TypedStatement::new("end_hooks_resolve_checkout", "SELECT 1", &[]);

/// Whether the run had an end request: the end window that it set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedEndRequest {
    NotRequested,
    WindowEndsAt(DateTime<Utc>),
}

/// The most hook runs in a chain of run end subjects that are themselves
/// hook runs: each is one level shallower in the same tree than the hook run
/// whose subject it is, and a hook run's depth is at least 1, so the tree
/// depth bound bounds the chain.
pub const HOOK_SUBJECT_CHAIN_MAXIMUM: usize = WORKFLOW_TREE_DEPTH_MAXIMUM as usize;

/// The input of a run whose end a run hook receives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedRunInput {
    /// A stored value and the codec context it is stored under: a scheduled
    /// run's first segment under its schedule's synthetic root, any other
    /// input under the tree's root.
    Value {
        stored: Vec<u8>,
        context: CodecContext,
    },
    /// The run is itself a hook run: its input is the end that its own
    /// stored reference names.
    EndHookInput(Box<ResolvedEndHookInput>),
}

/// The input of a run end as its row stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StoredRunInput {
    Value {
        stored: Vec<u8>,
        context: CodecContext,
    },
    /// A hook run's reference to its own subject.
    Reference(EndHookReference),
}

/// The end of a run, as a run hook receives it. `Input` is
/// [`ResolvedRunInput`]; the resolve reads the row with its stored input
/// first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRunEnd<Input = ResolvedRunInput> {
    pub run: WorkflowRunLocation,
    pub root_workflow_run_id: Uuid,
    pub workflow_version_id: i32,
    /// The name of the run's workflow.
    pub workflow_name: String,
    /// The number of the run's version.
    pub workflow_version: i16,
    /// The form of the run: a durable function or a graph.
    pub form: RunForm,
    /// The run's input.
    pub input: Input,
    pub end: RunEndKind,
    /// Why the run ended so: from its ending event.
    pub end_cause: ResolvedEndCause,
    /// The result of a completed run or the error of a failed one, stored form.
    pub stored_result_or_error: Option<Vec<u8>>,
    pub ended_at: DateTime<Utc>,
    pub end_request: ResolvedEndRequest,
}

impl<Input> ResolvedRunEnd<Input> {
    /// The end with no input, and its input. Pure.
    fn split_input(self) -> (ResolvedRunEnd<()>, Input) {
        let Self {
            run,
            root_workflow_run_id,
            workflow_version_id,
            workflow_name,
            workflow_version,
            form,
            input,
            end,
            end_cause,
            stored_result_or_error,
            ended_at,
            end_request,
        } = self;
        let without_input = ResolvedRunEnd {
            run,
            root_workflow_run_id,
            workflow_version_id,
            workflow_name,
            workflow_version,
            form,
            input: (),
            end,
            end_cause,
            stored_result_or_error,
            ended_at,
            end_request,
        };
        (without_input, input)
    }

    /// The same end with `input` as its input. Pure.
    fn with_input<Other>(self, input: Other) -> ResolvedRunEnd<Other> {
        ResolvedRunEnd {
            run: self.run,
            root_workflow_run_id: self.root_workflow_run_id,
            workflow_version_id: self.workflow_version_id,
            workflow_name: self.workflow_name,
            workflow_version: self.workflow_version,
            form: self.form,
            input,
            end: self.end,
            end_cause: self.end_cause,
            stored_result_or_error: self.stored_result_or_error,
            ended_at: self.ended_at,
            end_request: self.end_request,
        }
    }
}

/// The work of a step: a task run or a child workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedStepWork {
    /// A task step's task run, with the count of its attempts that a retry
    /// superseded (its CHECK keeps the attempt numbers at 32,766 or below).
    TaskRun {
        id: Uuid,
        superseded_attempts: u16,
    },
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
    /// Why the step ended so: from its task run end or its child run.
    pub end_cause: ResolvedStepEndCause,
    pub work: ResolvedStepWork,
    /// The input of the step's task run or child run, stored form.
    pub stored_input: Vec<u8>,
    pub outcome: ResolvedStepOutcome,
    /// When the run recorded the step's end.
    pub ended_at: DateTime<Utc>,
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

/// Resolves `reference` in `tx`, with the input of a subject that is itself
/// a hook run resolved from its own reference (see the module documentation).
///
/// Panics (a defect) on a chain of hook run subjects longer than
/// [`HOOK_SUBJECT_CHAIN_MAXIMUM`]: the depth rule of the hook start stops a
/// hook run past the tree depth bound.
pub(crate) async fn resolve_end_hook_input_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    reference: EndHookReference,
    deadline: WorkDeadline,
) -> Result<ResolvedEndHookInput, ResolveEndHookInputError> {
    let mut hook_subjects: Vec<ResolvedRunEnd<()>> = Vec::new();
    let mut next = reference;
    let innermost = loop {
        let end = match resolve_one_end_in(tx, log, next, deadline).await? {
            OneEnd::Step(step) => break ResolvedEndHookInput::Step(step),
            OneEnd::Run(end) => end,
        };
        let (end, stored_input) = end.split_input();
        match stored_input {
            StoredRunInput::Value { stored, context } => {
                let input = ResolvedRunInput::Value { stored, context };
                break ResolvedEndHookInput::Run(end.with_input(input));
            }
            StoredRunInput::Reference(inner) => {
                assert!(
                    hook_subjects.len() < HOOK_SUBJECT_CHAIN_MAXIMUM,
                    "end hook reference {reference:?}: the chain of run end subjects that \
                         are hook runs passes {HOOK_SUBJECT_CHAIN_MAXIMUM} levels at {inner:?}, \
                         deeper than the tree depth bound that the hook start enforces"
                );
                next = inner;
                hook_subjects.push(end);
            }
        }
    };
    Ok(hook_subjects
        .into_iter()
        .rev()
        .fold(innermost, |inner, end| {
            let input = ResolvedRunInput::EndHookInput(Box::new(inner));
            ResolvedEndHookInput::Run(end.with_input(input))
        }))
}

/// One end that a reference names, its run input as stored.
enum OneEnd {
    Run(ResolvedRunEnd<StoredRunInput>),
    Step(ResolvedStepEnd),
}

/// Resolves the one end that `reference` names in `tx`.
async fn resolve_one_end_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    reference: EndHookReference,
    deadline: WorkDeadline,
) -> Result<OneEnd, ResolveEndHookInputError> {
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
            run.map(OneEnd::Run)
                .ok_or_else(|| not_resolvable("the run has no ended row"))
        }
        HookSubject::StepEnd { step_seq } => {
            match read_step_end_in(tx, log, &leaves, reference.owner, step_seq, deadline).await? {
                StepEndRead::Ended(step) => Ok(OneEnd::Step(step)),
                StepEndRead::NotResolvable(cause) => Err(not_resolvable(cause)),
            }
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

/// The form of the workflow run `run` from its stored form code. A code
/// outside the form list breaks the table's CHECK.
fn run_form(run: Uuid, stored: i16) -> RunForm {
    match WorkflowForm::from_i16(stored) {
        Ok(form) => RunForm::of_workflow(form),
        Err(cause) => panic!("end hook resolve: run {run}: {cause}"),
    }
}

/// The end kind of a run in the stored state `stored`: `None` while the run
/// has not ended. A code outside the state list breaks the table's CHECK.
fn run_end_kind(run: Uuid, stored: i16) -> Option<RunEndKind> {
    let state = WorkflowRunState::from_db_code(stored).unwrap_or_else(|| {
        panic!("end hook resolve: run {run} has the state code {stored}, outside its CHECK")
    });
    match state {
        WorkflowRunState::Completed => Some(RunEndKind::Completed),
        WorkflowRunState::Failed => Some(RunEndKind::Failed),
        WorkflowRunState::Cancelled => Some(RunEndKind::Cancelled),
        WorkflowRunState::Expired => Some(RunEndKind::DeadlinePassed),
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => None,
    }
}

async fn read_run_end_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<Option<ResolvedRunEnd<StoredRunInput>>, BrokerError> {
    let sql = format!(
        "SELECT r.root_workflow_run_id, r.workflow_version_id, wf.name AS workflow_name, \
                wv.version AS workflow_version, r.form, r.input, r.state, r.result_or_error, \
                r.ended_at, r.end_window_ends_at, r.origin, r.segment, \
                sn.name AS schedule_name \
         FROM horsies.{} r \
         JOIN horsies.horsies_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
         JOIN horsies.horsies_workflows wf ON wf.workflow_id = wv.workflow_id \
         LEFT JOIN horsies.horsies_schedule_names sn ON sn.schedule_name_id = r.schedule_name_id \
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
    let Some(end) = run_end_kind(run.workflow_run_id, get(&row, "state")) else {
        panic!(
            "end hook resolve: run {} has ended_at set in a state that is no end, outside its \
             CHECK",
            run.workflow_run_id
        );
    };
    let event = read_run_ending_event_in(tx, log, &leaves.events, run, deadline).await?;
    let window: Option<DateTime<Utc>> = get(&row, "end_window_ends_at");
    let root_workflow_run_id: Uuid = get(&row, "root_workflow_run_id");
    Ok(Some(ResolvedRunEnd {
        run,
        root_workflow_run_id,
        input: stored_run_input(run.workflow_run_id, root_workflow_run_id, &row),
        workflow_version_id: get(&row, "workflow_version_id"),
        workflow_name: get(&row, "workflow_name"),
        workflow_version: get(&row, "workflow_version"),
        form: run_form(run.workflow_run_id, get(&row, "form")),
        end,
        end_cause: run_end_cause(run.workflow_run_id, end, event),
        stored_result_or_error: get(&row, "result_or_error"),
        ended_at: get(&row, "ended_at"),
        end_request: window.map_or(
            ResolvedEndRequest::NotRequested,
            ResolvedEndRequest::WindowEndsAt,
        ),
    }))
}

/// The stored input of the ended run of `row`: a value with its codec
/// context, or the reference of a hook run to its own subject. Pure.
///
/// Panics on an origin outside the run table's CHECK, and on a hook run's
/// input that is no end hook reference (the engine writes it).
fn stored_run_input(run: Uuid, root_workflow_run_id: Uuid, row: &Row) -> StoredRunInput {
    let origin_code: i16 = get(row, "origin");
    let origin = WorkflowOrigin::from_db_code(origin_code).unwrap_or_else(|| {
        panic!("end hook resolve: run {run} has origin {origin_code}, outside its CHECK")
    });
    let schedule_name: Option<String> = get(row, "schedule_name");
    let owner = StoredInputOwner {
        workflow_run_id: run,
        root_workflow_run_id,
        origin,
        segment: get(row, "segment"),
        schedule_name: schedule_name.as_deref(),
    };
    let stored: Vec<u8> = get(row, "input");
    match owner.input_form() {
        StoredInputForm::Value(context) => StoredRunInput::Value { stored, context },
        StoredInputForm::SubjectReference => {
            let reference = EndHookReference::decode(&stored).unwrap_or_else(|cause| {
                panic!(
                    "end hook resolve: the stored input of hook run {run} is no end hook \
                     reference: {cause}"
                )
            });
            StoredRunInput::Reference(reference)
        }
    }
}

/// The read of a step end: the end, or why the reference names no ended step
/// with work.
enum StepEndRead {
    Ended(ResolvedStepEnd),
    NotResolvable(&'static str),
}

/// The end of a task step's task run, as its task run end row stores it.
struct TaskRunEndFacts {
    outcome: RunEndKind,
    ended_by: AttemptEndedBy,
    error_code: Option<String>,
}

/// The work of an ended step and its end, as the step end row holds them.
enum StepWorkRow {
    TaskRun {
        id: Uuid,
        superseded_attempts: u16,
        end: Option<TaskRunEndFacts>,
    },
    ChildRun {
        id: Uuid,
        end: Option<RunEndKind>,
    },
}

impl StepWorkRow {
    fn resolved(&self) -> ResolvedStepWork {
        match self {
            Self::TaskRun {
                id,
                superseded_attempts,
                ..
            } => ResolvedStepWork::TaskRun {
                id: *id,
                superseded_attempts: *superseded_attempts,
            },
            Self::ChildRun { id, .. } => ResolvedStepWork::ChildRun(*id),
        }
    }
}

async fn read_step_end_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<StepEndRead, BrokerError> {
    let Some(row) = read_step_end_row_in(tx, log, leaves, run, step_seq, deadline).await? else {
        return Ok(StepEndRead::NotResolvable(
            "the step has no ended row with work",
        ));
    };
    let Some(work) = decode_step_work(&row) else {
        return Ok(StepEndRead::NotResolvable(
            "the step names no task run and no child run, or both",
        ));
    };
    let Some(stored_input) = get::<Option<Vec<u8>>>(&row, "work_input") else {
        return Ok(StepEndRead::NotResolvable("the step's work has no row"));
    };
    let Some(root_workflow_run_id) = get::<Option<Uuid>>(&row, "root_workflow_run_id") else {
        panic!(
            "end hook resolve: step {step_seq} of run {} has a step row and no run row",
            run.workflow_run_id
        );
    };
    let step_state = decode_step_state(get(&row, "state"));
    let end_cause =
        match step_end_cause_in(tx, log, leaves, run, step_state, &work, deadline).await? {
            Ok(cause) => cause,
            Err(not_resolvable) => return Ok(StepEndRead::NotResolvable(not_resolvable)),
        };
    Ok(StepEndRead::Ended(ResolvedStepEnd {
        run,
        root_workflow_run_id,
        step_seq,
        step_state,
        end_cause,
        work: work.resolved(),
        stored_input,
        outcome: decode_outcome(&row),
        ended_at: get(&row, "ended_at"),
    }))
}

async fn read_step_end_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<Option<Row>, BrokerError> {
    let sql = format!(
        "SELECT s.state, s.task_run_id, s.child_workflow_run_id, s.ended_at, o.outcome_kind, \
                o.error_code_id, o.envelope, coalesce(t.input, c.input) AS work_input, \
                (SELECT r.root_workflow_run_id FROM horsies.{runs} r \
                  WHERE r.id = s.workflow_run_id AND r.retention_class_id = s.retention_class_id) \
                  AS root_workflow_run_id, \
                e.outcome AS task_end_outcome, e.ended_by AS task_ended_by, \
                ec.code AS task_error_code, \
                (SELECT count(*) FROM horsies.horsies_task_run_superseded_attempts a \
                  WHERE a.task_run_id = s.task_run_id \
                    AND a.retention_class_id = s.retention_class_id) AS superseded_attempts, \
                c.state AS child_state \
         FROM horsies.{steps} s \
         LEFT JOIN horsies.{outcomes} o \
           ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
          AND o.retention_class_id = s.retention_class_id \
         LEFT JOIN horsies.horsies_task_runs t \
           ON t.id = s.task_run_id AND t.retention_class_id = s.retention_class_id \
         LEFT JOIN horsies.horsies_task_run_ends e \
           ON e.task_run_id = s.task_run_id AND e.retention_class_id = s.retention_class_id \
         LEFT JOIN horsies.horsies_error_codes ec ON ec.error_code_id = e.error_code_id \
         LEFT JOIN horsies.{runs} c \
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
    Ok(first_row(rows))
}

/// The work of the step row and its end; `None` when the row names no work
/// or both kinds.
fn decode_step_work(row: &Row) -> Option<StepWorkRow> {
    let task_run: Option<Uuid> = get(row, "task_run_id");
    let child_run: Option<Uuid> = get(row, "child_workflow_run_id");
    match (task_run, child_run) {
        (Some(id), None) => Some(StepWorkRow::TaskRun {
            id,
            superseded_attempts: superseded_attempts(id, get(row, "superseded_attempts")),
            end: decode_task_run_end(id, row),
        }),
        (None, Some(id)) => {
            let state: Option<i16> = get(row, "child_state");
            Some(StepWorkRow::ChildRun {
                id,
                end: state.and_then(|stored| run_end_kind(id, stored)),
            })
        }
        (None, None) | (Some(_), Some(_)) => None,
    }
}

/// The superseded attempt count of `task_run`: its CHECK keeps the attempt
/// numbers of the rows at 32,766 or below.
fn superseded_attempts(task_run: Uuid, counted: i64) -> u16 {
    u16::try_from(counted).unwrap_or_else(|_| {
        panic!(
            "end hook resolve: task run {task_run} has {counted} superseded attempts, outside \
             the CHECK of their attempt numbers"
        )
    })
}

/// The task run end of a task step's row; `None` when it has no end row.
fn decode_task_run_end(task_run: Uuid, row: &Row) -> Option<TaskRunEndFacts> {
    let outcome: Option<i16> = get(row, "task_end_outcome");
    let ended_by: Option<i16> = get(row, "task_ended_by");
    let (outcome, ended_by) = match (outcome, ended_by) {
        (Some(outcome), Some(ended_by)) => (outcome, ended_by),
        (None, None) => return None,
        (found_outcome, found_by) => panic!(
            "end hook resolve: the end of task run {task_run} has outcome {found_outcome:?} and \
             ended_by {found_by:?}, outside its NOT NULL columns"
        ),
    };
    Some(TaskRunEndFacts {
        outcome: RunEndKind::from_db_code(outcome)
            .unwrap_or_else(|| task_end_outside_check(task_run, "outcome", outcome)),
        ended_by: AttemptEndedBy::from_db_code(ended_by)
            .unwrap_or_else(|| task_end_outside_check(task_run, "ended_by", ended_by)),
        error_code: get(row, "task_error_code"),
    })
}

/// A task run end column whose stored code its CHECK does not admit.
fn task_end_outside_check(task_run: Uuid, column: &str, stored: i16) -> ! {
    panic!(
        "end hook resolve: the end of task run {task_run} has the {column} {stored}, outside its \
         CHECK"
    )
}

/// Why the ended step `step_state` ended: its task run end, or the ending
/// event of its child run (read here), or its release. The outer error is a
/// failed statement; the inner one says why the reference does not resolve.
async fn step_end_cause_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    run: WorkflowRunLocation,
    step_state: ResolvedStepState,
    work: &StepWorkRow,
    deadline: WorkDeadline,
) -> Result<Result<ResolvedStepEndCause, &'static str>, BrokerError> {
    let released = match step_state {
        ResolvedStepState::Released => true,
        ResolvedStepState::Succeeded | ResolvedStepState::Failed | ResolvedStepState::Cancelled => {
            false
        }
    };
    match work {
        StepWorkRow::TaskRun { id, end, .. } => {
            assert!(
                !released,
                "end hook resolve: task step of run {} with task run {id} is released, outside \
                 its CHECK",
                run.workflow_run_id
            );
            let Some(facts) = end else {
                return Ok(Err("the step's task run has no task run end"));
            };
            let error_code = facts.error_code.as_deref();
            let cause = task_run_end_cause(*id, facts.outcome, facts.ended_by, error_code);
            Ok(Ok(ResolvedStepEndCause::WorkEnded(cause)))
        }
        StepWorkRow::ChildRun { .. } if released => Ok(Ok(ResolvedStepEndCause::ChildReleased)),
        StepWorkRow::ChildRun { end: None, .. } => {
            Ok(Err("the child run of an ended child step has not ended"))
        }
        StepWorkRow::ChildRun { id, end: Some(end) } => {
            let child = WorkflowRunLocation {
                workflow_run_id: *id,
                retention_class_id: run.retention_class_id,
            };
            let event = read_run_ending_event_in(tx, log, &leaves.events, child, deadline).await?;
            let cause = run_end_cause(*id, *end, event);
            Ok(Ok(ResolvedStepEndCause::WorkEnded(cause)))
        }
    }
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
