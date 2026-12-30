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
//! A step whose start was refused has no task run and no child run. Its hook runs
//! store its whole end ([`super::refused_step`]), and nothing is read for it.
//!
//! A run end whose run is itself a hook workflow run stores no input value:
//! its input is the end that its own reference names, resolved the same way
//! in the same snapshot, down to a subject whose input is a value. Each such
//! subject is one level shallower in the same tree, so the chain has at most
//! [`HOOK_SUBJECT_CHAIN_MAXIMUM`] levels; a longer one is a defect.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, first_row, query_unnamed_in, roll_back, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::ops::list_runs::RunForm;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::partitions::drop_order::leaves_in_drop_order;
use crate::workflow_engine::hooks::end_cause::{
    read_run_ending_event_in, run_end_cause, task_run_end_cause, ResolvedEndCause,
    ResolvedStepEndCause,
};
use crate::workflow_engine::hooks::input_text::{end_hook_input_text, EndHookInputTextError};
use crate::workflow_engine::hooks::model::{HookRun, HookSubject};
use crate::workflow_engine::hooks::reference::EndHookReference;
use crate::workflow_engine::hooks::refused_step::{RefusedStepEnd, REFUSED_STEP_END_FORMAT};
use crate::workflow_engine::signals::{workflow_run_leaves_in, WorkflowRunLeaves};
use crate::workflow_engine::stored_input::{StoredInputForm, StoredInputOwner};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind, WorkflowOrigin, WorkflowRunState};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::WORKFLOW_TREE_DEPTH_MAXIMUM;
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};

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
    /// The run is a hook run: the end of its own subject.
    HookSubject(StoredHookSubject),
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
    KeptRunning,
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

/// The input of a hook run: its subject's end, from the rows that its reference
/// names, or as the hook run stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedEndHookInput {
    Run(ResolvedRunEnd),
    Step(ResolvedStepEnd),
    /// The end of a step whose start was refused.
    RefusedStep(RefusedStepEnd),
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
/// Errors: a failed statement; a row that breaks its contract, or a chain of
/// hook run subjects longer than [`HOOK_SUBJECT_CHAIN_MAXIMUM`], which the
/// depth rule of the hook start never lets grow
/// ([`BrokerError::ReadContract`]); a reference that names no ended subject.
#[compiled_once]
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
            StoredRunInput::HookSubject(StoredHookSubject::Reference(inner)) => {
                if hook_subjects.len() >= HOOK_SUBJECT_CHAIN_MAXIMUM {
                    return Err(BrokerError::from(chain_too_long(reference, inner)).into());
                }
                next = inner;
                hook_subjects.push(end);
            }
            StoredRunInput::HookSubject(StoredHookSubject::RefusedStep(refused)) => {
                hook_subjects.push(end);
                break ResolvedEndHookInput::RefusedStep(refused);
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

/// The breach of the chain of `reference`, which `inner` takes past its bound.
/// Pure.
fn chain_too_long(reference: EndHookReference, inner: EndHookReference) -> ContractBreach {
    ContractBreach::impossible(
        reference_text(reference),
        format!(
            "its chain of ended hook runs passes {HOOK_SUBJECT_CHAIN_MAXIMUM} levels at {}",
            reference_text(inner)
        ),
    )
}

/// `reference` in the text of a breach. Pure.
fn reference_text(reference: EndHookReference) -> String {
    format!(
        "the reference to {} of workflow run {}",
        reference.subject, reference.owner.workflow_run_id
    )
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

/// The subject of a hook run, from its stored input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredHookSubject {
    /// The reference to the rows of its end.
    Reference(EndHookReference),
    /// The end of a step whose start was refused, which has no rows to read.
    RefusedStep(RefusedStepEnd),
}

/// The stored input of a hook run (origin 5 or 6): the end of its subject, in one
/// of the forms of [`StoredHookSubject`].
#[derive(Debug, Clone, Copy)]
pub struct StoredHookInput<'a> {
    pub hook_run: HookRun,
    pub stored: &'a [u8],
}

impl StoredHookInput<'_> {
    /// The hook run in the text of a breach. Pure.
    fn hook_run_text(&self) -> String {
        match self.hook_run {
            HookRun::Task(id) => format!("hook task run {id}"),
            HookRun::Workflow(id) => format!("hook workflow run {id}"),
        }
    }

    /// The subject. The engine writes it. Pure.
    ///
    /// Errors: bytes that hold no subject.
    fn decode(&self) -> Result<StoredHookSubject, ContractBreach> {
        let subject = || format!("the stored input of {}", self.hook_run_text());
        match self.stored.first() {
            Some(&REFUSED_STEP_END_FORMAT) => RefusedStepEnd::decode(self.stored)
                .map(StoredHookSubject::RefusedStep)
                .map_err(|cause| ContractBreach::does_not_decode(subject(), cause)),
            Some(_) | None => EndHookReference::decode(self.stored)
                .map(StoredHookSubject::Reference)
                .map_err(|cause| ContractBreach::does_not_decode(subject(), cause)),
        }
    }
}

/// The input text of the hook run of `stored`, in one snapshot of its own (see
/// [`resolve_end_hook_input_text_in`]).
pub async fn resolve_end_hook_input_text(
    pool: &CorePool,
    log: StatementLog,
    stored: StoredHookInput<'_>,
    codec: Option<&dyn ValueCodec>,
) -> Result<Result<Vec<u8>, EndHookInputTextError>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &RESOLVE_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let text = resolve_end_hook_input_text_in(&mut tx, log, stored, codec, deadline).await;
    roll_back(tx, deadline).await?;
    text
}

/// The input text of the hook run of `stored`, read in `tx`. Reads only.
///
/// A refused step has its end in the stored input itself, and nothing is read. For
/// every other subject the engine writes a reference, and a live hook run keeps its tree's
/// range open, so the subject's rows are there. A rerun source reads its own
/// row in the same range, so the same holds for it.
///
/// Errors: a failed statement, or a reference or a row of the subject that
/// breaks its contract ([`BrokerError::ReadContract`]) (outer); a value that
/// the codec cannot decode or erased (inner).
#[compiled_once]
pub async fn resolve_end_hook_input_text_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    stored: StoredHookInput<'_>,
    codec: Option<&dyn ValueCodec>,
    deadline: WorkDeadline,
) -> Result<Result<Vec<u8>, EndHookInputTextError>, BrokerError> {
    let reference = match stored.decode()? {
        StoredHookSubject::Reference(reference) => reference,
        StoredHookSubject::RefusedStep(refused) => {
            let resolved = ResolvedEndHookInput::RefusedStep(refused);
            return Ok(end_hook_input_text(&resolved, codec)?);
        }
    };
    match resolve_end_hook_input_in(tx, log, reference, deadline).await {
        Ok(resolved) => Ok(end_hook_input_text(&resolved, codec)?),
        Err(ResolveEndHookInputError::Database(cause)) => Err(cause),
        Err(ResolveEndHookInputError::SubjectNotResolvable { reference, cause }) => {
            Err(ContractBreach::impossible(
                stored.hook_run_text(),
                format!("{} does not resolve: {cause}", reference_text(reference)),
            )
            .into())
        }
    }
}

/// The names of the two reads in logs and decode errors.
const RUN_END_STATEMENT: &str = "end_hooks_resolve_run_end";
const STEP_END_STATEMENT: &str = "end_hooks_resolve_step_end";

/// One column of the run end row: the statement names its type.
fn run_end_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: RUN_END_STATEMENT,
        column,
        cause,
    })
}

/// One column of the step end row: the statement names its type.
fn step_end_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: STEP_END_STATEMENT,
        column,
        cause,
    })
}

/// The workflow run `run` as the subject of a breach. Pure.
fn workflow_run(run: Uuid) -> String {
    format!("workflow run {run}")
}

/// The form of the workflow run `run` from its stored form code. Pure.
///
/// Errors: a code outside the form list.
fn run_form(run: Uuid, stored: i16) -> Result<RunForm, ContractBreach> {
    WorkflowForm::from_i16(stored)
        .map(RunForm::of_workflow)
        .map_err(|_outside| ContractBreach::outside_its_set(workflow_run(run), "form", stored))
}

/// The end kind of a run in the stored state `stored`: `None` while the run
/// has not ended. Pure.
///
/// Errors: a code outside the state list.
fn run_end_kind(run: Uuid, stored: i16) -> Result<Option<RunEndKind>, ContractBreach> {
    let state = WorkflowRunState::from_db_code(stored)
        .ok_or_else(|| ContractBreach::outside_its_set(workflow_run(run), "state", stored))?;
    Ok(match state {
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
    })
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
         FROM perennial.{} r \
         JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = r.workflow_version_id \
         JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
         LEFT JOIN perennial.perennial_schedule_names sn ON sn.schedule_name_id = r.schedule_name_id \
         WHERE r.id = $1 AND r.retention_class_id = $2 AND r.ended_at IS NOT NULL",
        leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        RUN_END_STATEMENT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run.workflow_run_id, &run.retention_class_id],
        deadline,
    )
    .await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let run_id = run.workflow_run_id;
    let Some(end) = run_end_kind(run_id, run_end_column(&row, "state")?)? else {
        return Err(ContractBreach::impossible(
            workflow_run(run_id),
            "it has an end time in a state that is no end",
        )
        .into());
    };
    let event = read_run_ending_event_in(tx, log, &leaves.events, run, deadline).await?;
    let window: Option<DateTime<Utc>> = run_end_column(&row, "end_window_ends_at")?;
    let root_workflow_run_id: Uuid = run_end_column(&row, "root_workflow_run_id")?;
    Ok(Some(ResolvedRunEnd {
        run,
        root_workflow_run_id,
        input: stored_run_input(run_id, root_workflow_run_id, &row)?,
        workflow_version_id: run_end_column(&row, "workflow_version_id")?,
        workflow_name: run_end_column(&row, "workflow_name")?,
        workflow_version: run_end_column(&row, "workflow_version")?,
        form: run_form(run_id, run_end_column(&row, "form")?)?,
        end,
        end_cause: run_end_cause(run_id, end, event)?,
        stored_result_or_error: run_end_column(&row, "result_or_error")?,
        ended_at: run_end_column(&row, "ended_at")?,
        end_request: window.map_or(
            ResolvedEndRequest::NotRequested,
            ResolvedEndRequest::WindowEndsAt,
        ),
    }))
}

/// The stored input of the ended run of `row`: a value with its codec
/// context, or the subject of a hook run. Pure.
///
/// Errors: a column that does not decode; an origin outside the run table's
/// CHECK, a scheduled run with no schedule name, a hook run whose input
/// holds no subject.
fn stored_run_input(
    run: Uuid,
    root_workflow_run_id: Uuid,
    row: &Row,
) -> Result<StoredRunInput, BrokerError> {
    let origin_code: i16 = run_end_column(row, "origin")?;
    let origin = WorkflowOrigin::from_db_code(origin_code)
        .ok_or_else(|| ContractBreach::outside_its_set(workflow_run(run), "origin", origin_code))?;
    let schedule_name: Option<String> = run_end_column(row, "schedule_name")?;
    let owner = StoredInputOwner {
        workflow_run_id: run,
        root_workflow_run_id,
        origin,
        segment: run_end_column(row, "segment")?,
        schedule_name: schedule_name.as_deref(),
    };
    let stored: Vec<u8> = run_end_column(row, "input")?;
    match owner.input_form()? {
        StoredInputForm::Value(context) => Ok(StoredRunInput::Value { stored, context }),
        StoredInputForm::HookSubject => {
            let input = StoredHookInput {
                hook_run: HookRun::Workflow(run),
                stored: &stored,
            };
            Ok(StoredRunInput::HookSubject(input.decode()?))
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
    let Some(work) = decode_step_work(&row)? else {
        return Ok(StepEndRead::NotResolvable(
            "the step names no task run and no child run, or both",
        ));
    };
    let work_input: Option<Vec<u8>> = step_end_column(&row, "work_input")?;
    let Some(stored_input) = work_input else {
        return Ok(StepEndRead::NotResolvable("the step's work has no row"));
    };
    let step = || format!("step {step_seq} of workflow run {}", run.workflow_run_id);
    let root: Option<Uuid> = step_end_column(&row, "root_workflow_run_id")?;
    let root_workflow_run_id = root.ok_or_else(|| {
        let place = format!("{}, which holds the step of a hook", leaves.run);
        ContractBreach::row_missing(workflow_run(run.workflow_run_id), place)
    })?;
    let step_state = decode_step_state(step(), step_end_column(&row, "state")?)?;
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
        outcome: decode_outcome(step(), &row)?,
        ended_at: step_end_column(&row, "ended_at")?,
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
    // The unused WITH part takes the locks of the leaves in the order of their drop
    // (`leaves_in_drop_order`): without it the joins below take them in another order. The
    // scan `core/tests/leaf_lock_order.rs` accepts this statement because of it.
    let sql = format!(
        "{in_drop_order}\
         SELECT s.state, s.task_run_id, s.child_workflow_run_id, s.ended_at, o.outcome_kind, \
                o.error_code_id, o.envelope, coalesce(t.input, c.input) AS work_input, \
                (SELECT r.root_workflow_run_id FROM perennial.{runs} r \
                  WHERE r.id = s.workflow_run_id AND r.retention_class_id = s.retention_class_id) \
                  AS root_workflow_run_id, \
                e.outcome AS task_end_outcome, e.ended_by AS task_ended_by, \
                ec.code AS task_error_code, \
                (SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts a \
                  WHERE a.task_run_id = s.task_run_id \
                    AND a.retention_class_id = s.retention_class_id) AS superseded_attempts, \
                c.state AS child_state \
         FROM perennial.{steps} s \
         LEFT JOIN perennial.{outcomes} o \
           ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq \
          AND o.retention_class_id = s.retention_class_id \
         LEFT JOIN perennial.perennial_task_runs t \
           ON t.id = s.task_run_id AND t.retention_class_id = s.retention_class_id \
         LEFT JOIN perennial.perennial_task_run_ends e \
           ON e.task_run_id = s.task_run_id AND e.retention_class_id = s.retention_class_id \
         LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
         LEFT JOIN perennial.{runs} c \
           ON c.id = s.child_workflow_run_id AND c.retention_class_id = s.retention_class_id \
         WHERE s.workflow_run_id = $1 AND s.step_seq = $2 AND s.retention_class_id = $3 \
           AND s.state IN (4, 5, 7, 8) AND s.kind IN (1, 2, 3, 4)",
        in_drop_order = leaves_in_drop_order(&[
            ("perennial_workflow_runs", &leaves.run),
            ("perennial_workflow_run_steps", &leaves.steps),
            ("perennial_workflow_run_step_outcomes", &leaves.outcomes),
        ]),
        steps = leaves.steps,
        outcomes = leaves.outcomes,
        runs = leaves.run
    );
    let rows = query_unnamed_in(
        tx,
        log,
        STEP_END_STATEMENT,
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
/// or both kinds. Pure.
///
/// Errors: a column that does not decode; a broken end of the work.
fn decode_step_work(row: &Row) -> Result<Option<StepWorkRow>, BrokerError> {
    let task_run: Option<Uuid> = step_end_column(row, "task_run_id")?;
    let child_run: Option<Uuid> = step_end_column(row, "child_workflow_run_id")?;
    match (task_run, child_run) {
        (Some(id), None) => {
            let counted: i64 = step_end_column(row, "superseded_attempts")?;
            Ok(Some(StepWorkRow::TaskRun {
                id,
                superseded_attempts: superseded_attempts(id, counted)?,
                end: decode_task_run_end(id, row)?,
            }))
        }
        (None, Some(id)) => {
            let state: Option<i16> = step_end_column(row, "child_state")?;
            let end = match state {
                Some(stored) => run_end_kind(id, stored)?,
                None => None,
            };
            Ok(Some(StepWorkRow::ChildRun { id, end }))
        }
        (None, None) | (Some(_), Some(_)) => Ok(None),
    }
}

/// The superseded attempt count of `task_run`. Pure.
///
/// Errors: a count that no attempt number holds.
fn superseded_attempts(task_run: Uuid, counted: i64) -> Result<u16, ContractBreach> {
    u16::try_from(counted).map_err(|_above| {
        ContractBreach::impossible(
            format!("task run {task_run}"),
            format!("it has {counted} superseded attempts, more than an attempt number holds"),
        )
    })
}

/// The task run end of a task step's row; `None` when it has no end row. Pure.
///
/// Errors: a column that does not decode; an end with only one of its outcome
/// and its ender, or with a code outside its CHECK.
fn decode_task_run_end(task_run: Uuid, row: &Row) -> Result<Option<TaskRunEndFacts>, BrokerError> {
    let outcome: Option<i16> = step_end_column(row, "task_end_outcome")?;
    let ended_by: Option<i16> = step_end_column(row, "task_ended_by")?;
    let end_of = || format!("the end of task run {task_run}");
    let (outcome, ended_by) = match (outcome, ended_by) {
        (Some(outcome), Some(ended_by)) => (outcome, ended_by),
        (None, None) => return Ok(None),
        (found_outcome, found_by) => {
            return Err(ContractBreach::impossible(
                end_of(),
                format!("it has the outcome {found_outcome:?} and the ender {found_by:?}"),
            )
            .into())
        }
    };
    Ok(Some(TaskRunEndFacts {
        outcome: RunEndKind::from_db_code(outcome)
            .ok_or_else(|| ContractBreach::outside_its_set(end_of(), "outcome", outcome))?,
        ended_by: AttemptEndedBy::from_db_code(ended_by)
            .ok_or_else(|| ContractBreach::outside_its_set(end_of(), "ender", ended_by))?,
        error_code: step_end_column(row, "task_error_code")?,
    }))
}

/// Why the ended step `step_state` ended: its task run end, or the ending
/// event of its child run (read here), or its state "kept running".
///
/// Errors (outer): a failed statement; a broken end of the work. The inner one
/// says why the reference does not resolve.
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
        ResolvedStepState::KeptRunning => true,
        ResolvedStepState::Succeeded | ResolvedStepState::Failed | ResolvedStepState::Cancelled => {
            false
        }
    };
    match work {
        StepWorkRow::TaskRun { id, .. } if released => Err(ContractBreach::impossible(
            format!("task run {id} of workflow run {}", run.workflow_run_id),
            "its step is a kept running child, which only the step of a child run can be",
        )
        .into()),
        StepWorkRow::TaskRun { id, end, .. } => {
            let Some(facts) = end else {
                return Ok(Err("the step's task run has no task run end"));
            };
            let error_code = facts.error_code.as_deref();
            let cause = task_run_end_cause(*id, facts.outcome, facts.ended_by, error_code)?;
            Ok(Ok(ResolvedStepEndCause::WorkEnded(cause)))
        }
        StepWorkRow::ChildRun { .. } if released => Ok(Ok(ResolvedStepEndCause::ChildKeptRunning)),
        StepWorkRow::ChildRun { end: None, .. } => {
            Ok(Err("the child run of an ended child step has not ended"))
        }
        StepWorkRow::ChildRun { id, end: Some(end) } => {
            let child = WorkflowRunLocation {
                workflow_run_id: *id,
                retention_class_id: run.retention_class_id,
            };
            let event = read_run_ending_event_in(tx, log, &leaves.events, child, deadline).await?;
            let cause = run_end_cause(*id, *end, event)?;
            Ok(Ok(ResolvedStepEndCause::WorkEnded(cause)))
        }
    }
}

/// The end state of the row of `step`, which the read selected by its ended
/// states. Pure.
///
/// Errors: another state.
fn decode_step_state(step: String, stored: i16) -> Result<ResolvedStepState, ContractBreach> {
    match stored {
        4 => Ok(ResolvedStepState::Succeeded),
        5 => Ok(ResolvedStepState::Failed),
        7 => Ok(ResolvedStepState::Cancelled),
        8 => Ok(ResolvedStepState::KeptRunning),
        other => Err(ContractBreach::outside_its_set(step, "ended state", other)),
    }
}

/// The outcome row of `step`: its CHECK ties the error code to a failed kind.
/// Pure.
///
/// Errors: a column that does not decode; another pair of kind and code.
fn decode_outcome(step: String, row: &Row) -> Result<ResolvedStepOutcome, BrokerError> {
    let kind: Option<i16> = step_end_column(row, "outcome_kind")?;
    let code: Option<i32> = step_end_column(row, "error_code_id")?;
    let stored_envelope: Option<Vec<u8>> = step_end_column(row, "envelope")?;
    match (kind, code) {
        (None, None) => Ok(ResolvedStepOutcome::NoOutcomeRow),
        (Some(1), None) => Ok(ResolvedStepOutcome::Succeeded { stored_envelope }),
        (Some(2), Some(error_code_id)) => Ok(ResolvedStepOutcome::Failed {
            error_code_id,
            stored_envelope,
        }),
        (found_kind, found_code) => Err(ContractBreach::impossible(
            step,
            format!("its outcome has the kind {found_kind:?} and the error code {found_code:?}"),
        )
        .into()),
    }
}
