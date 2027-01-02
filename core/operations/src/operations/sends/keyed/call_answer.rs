//! `CallAnswer`: the answer of a call that the caller's transaction deferred
//! (v9 `call_answer`).
//!
//! The call is in one of four states: applied, committed and not yet applied,
//! not committed yet, or not committed ([`CallAnswerState`]). The states are
//! answers. A call that the apply refused, and a call whose record retention
//! swept before the answer was read, are refusals: the stored refusal becomes
//! the class of the v9 `CallApplyRefusal` or `ApplyRefused`
//! ([`stored_refusal_kind`]); the swept record is `OutcomeUnknowable`.
//!
//! Reads only: a lost reply is `TransientError(DATABASE_CONNECTION_LOST)`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::signals::{
    location_of_refused_run, read_refused_run_facts, signal_refusal_kind_of_stored,
    stored_answer_site,
};
use crate::operations::sends::task_send::convert::absent_source_failure;
use crate::operations::{
    CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture, StatementAccess,
};
use perennial_core_db::db::{
    ConnectionEnvironment, CorePool, LoopWork, ParameterType, TypedStatement,
};
use perennial_core_model::core::config::app_databases::{AppDatabaseName, SeparateAppDatabase};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::refusal::{
    ApplyRefusedCause, BatchIndex, BatchItemCause, CallField, ContractDefect, CoreComponent,
    DefectCause, Failure, NameKind, NamedTarget, NonEmptyRunIds, RefusalCode, RefusalKind,
    RegisteredName, RunId, RunsToReconcile, StoredWhat, SubjectTarget, TaskRunId, WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, first_row, read_on, StatementLog,
};
use perennial_core_store::broker::history_reads::read_task_run_definition;
use perennial_core_store::broker::outbox::{
    call_answer_outbox, call_answer_perennial, AppOutbox, AppliedCommandOutcome, CallAnswerOutcome,
    CallRefusedAtApply, CallerCommandKind, DeferredCallRecord, DeferredVerb, Keying,
    SignalRefusedAtApply,
};
use perennial_core_store::broker::pools::{app_outbox_relay_pool, PoolSettingsError};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::reads::TaskReadOutcome;

/// The name and the capacity of the run limit with the id `$1`.
static RUN_LIMIT_BY_ID: TypedStatement = TypedStatement::new(
    "call_answer_run_limit_by_id",
    "SELECT name, max_open FROM perennial.perennial_run_limits WHERE run_limit_id = $1",
    &[ParameterType::Int4],
);

/// Where the call was deferred, and what the answer reads for it.
#[derive(Debug, Clone)]
pub enum CallAnswerSource {
    /// The call was made on the Perennial database. `expected_database` is the
    /// name that the client gives its app database; the call must name it.
    Perennial { expected_database: AppDatabaseName },
    /// The call was deferred into the outbox of a separate app database.
    App(Arc<SeparateOutbox>),
}

/// The outbox of a separate app database, and what a pool on that database
/// opens from. The answer of a call reads it more than once when a read meets
/// a passing fault: each read opens its own pool and closes it.
#[derive(Debug)]
pub struct SeparateOutbox {
    pub outbox: AppOutbox,
    /// The app database as the client declares it.
    pub declared: SeparateAppDatabase,
    /// The settings of the Perennial database of the client: the pool takes its
    /// checkout wait and its socket settings from them.
    pub config: PostgresConfig,
}

impl SeparateOutbox {
    /// A pool on the app database. It connects at its first checkout.
    ///
    /// Errors: the failure of the pool settings, for the call at `site`: a
    /// URL, a TLS file or an environment that cannot be read.
    fn open_pool(&self, site: &CallSite) -> Result<CorePool, Failure> {
        let environment = ConnectionEnvironment::capture()
            .map_err(|cause| PoolSettingsError::Environment(cause).failure(site))?;
        app_outbox_relay_pool(
            self.declared.database_url(),
            &self.config,
            LoopWork::NoLoops,
            &environment,
        )
        .map_err(|error| error.failure(site))
    }
}

/// The state of a held call that `call_answer` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallAnswerState {
    /// The call committed and was applied; this is its own answer.
    Applied(AppliedCommandOutcome),
    /// The call committed in the caller's transaction; Perennial has not
    /// applied it yet.
    NotYetApplied,
    /// No record of the call yet, and its id can still commit: the caller's
    /// transaction may still be open.
    NotCommittedYet,
    /// The caller's transaction rolled back, or a failover lost it before it
    /// reached the new primary. The call never applies.
    NotCommitted,
}

/// The answer of the held call `call`.
#[derive(Debug, Clone)]
pub struct CallAnswer {
    pub call: DeferredCallRecord,
    pub source: CallAnswerSource,
}

fn answer_site() -> CallSite {
    CallSite {
        call: CallName::HeldAnswer,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// Whether the call is a batch: its stored refusal names an item.
const fn is_batch(kind: CallerCommandKind) -> bool {
    match kind {
        CallerCommandKind::TaskSendBatch | CallerCommandKind::WorkflowStartBatch => true,
        CallerCommandKind::WorkflowStart
        | CallerCommandKind::Signal
        | CallerCommandKind::TaskSend
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::SignalOrStart
        | CallerCommandKind::WorkflowRerun => false,
    }
}

/// Whether the run ids of the call name task runs.
const fn names_task_runs(kind: CallerCommandKind) -> bool {
    match kind {
        CallerCommandKind::TaskSend
        | CallerCommandKind::TaskSendBatch
        | CallerCommandKind::TaskRerun => true,
        CallerCommandKind::WorkflowStart
        | CallerCommandKind::Signal
        | CallerCommandKind::SignalOrStart
        | CallerCommandKind::WorkflowStartBatch
        | CallerCommandKind::WorkflowRerun => false,
    }
}

/// The refusals that the apply of a send, a start or a rerun of one run can
/// store, whatever the verb: the run limit, the id range, the apply itself.
const SINGLE_RUN_REFUSALS: &[RefusalCode] = &[
    RefusalCode::RunLimitFull,
    RefusalCode::IdRangeClosed,
    RefusalCode::ValueErased,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

const BATCH_REFUSALS: &[RefusalCode] = &[
    RefusalCode::BatchItemRunLimitFull,
    RefusalCode::IdRangeClosed,
    RefusalCode::ValueErased,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

const BATCH_KEYED_REFUSALS: &[RefusalCode] = &[
    RefusalCode::BatchItemKeyConflict,
    RefusalCode::BatchItemRunLimitFull,
    RefusalCode::IdRangeClosed,
    RefusalCode::ValueErased,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

const SEND_OR_START_KEYED_REFUSALS: &[RefusalCode] = &[
    RefusalCode::KeyConflict,
    RefusalCode::RunLimitFull,
    RefusalCode::IdRangeClosed,
    RefusalCode::ValueErased,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

const RERUN_REFUSALS: &[RefusalCode] = &[
    RefusalCode::RerunRefusedSourceCompleted,
    RefusalCode::RerunRefusedSourceNotEnded,
    RefusalCode::RerunSourceIsChild,
    RefusalCode::RunLimitFull,
    RefusalCode::RunNotFound,
    RefusalCode::RunDroppedByRetention,
    RefusalCode::RunDroppedOutsideRetention,
    RefusalCode::RunOfAnotherDefinition,
    RefusalCode::IdRangeClosed,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

const RERUN_KEYED_REFUSALS: &[RefusalCode] = &[
    RefusalCode::KeyConflict,
    RefusalCode::RerunRefusedSourceCompleted,
    RefusalCode::RerunRefusedSourceNotEnded,
    RefusalCode::RerunSourceIsChild,
    RefusalCode::RunLimitFull,
    RefusalCode::RunNotFound,
    RefusalCode::RunDroppedByRetention,
    RefusalCode::RunDroppedOutsideRetention,
    RefusalCode::RunOfAnotherDefinition,
    RefusalCode::IdRangeClosed,
    RefusalCode::ValueErased,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

const SIGNAL_REFUSALS: &[RefusalCode] = &[
    RefusalCode::RunNotFound,
    RefusalCode::RunDroppedByRetention,
    RefusalCode::RunDroppedOutsideRetention,
    RefusalCode::RunNotFoundMayStillCommit,
    RefusalCode::RunOfAnotherDefinition,
    RefusalCode::RunAlreadyEnded,
    RefusalCode::SignalRefusedWorkflowRunEnding,
    RefusalCode::SignalBufferFull,
    RefusalCode::SignalDedupKeyConflict,
    RefusalCode::ValueErased,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

const SIGNAL_OR_START_REFUSALS: &[RefusalCode] = &[
    RefusalCode::KeyRunEnding,
    RefusalCode::KeyRunEndedInsideWindow,
    RefusalCode::KeyRunEndedKeyKeptForever,
    RefusalCode::RunLimitFull,
    RefusalCode::SignalBufferFull,
    RefusalCode::SignalDedupKeyConflict,
    RefusalCode::IdRangeClosed,
    RefusalCode::ValueErased,
    RefusalCode::ApplyRefused,
    RefusalCode::OutcomeUnknowable,
];

/// The refusals that the held answer of `verb` can hold, beyond the codes of
/// an unread answer (invalid call, deploy, transient). Pure.
pub const fn held_refusals(verb: DeferredVerb) -> &'static [RefusalCode] {
    match verb {
        DeferredVerb::TaskSend | DeferredVerb::WorkflowStart => SINGLE_RUN_REFUSALS,
        DeferredVerb::TaskSendKeyed | DeferredVerb::WorkflowStartKeyed => {
            SEND_OR_START_KEYED_REFUSALS
        }
        DeferredVerb::TaskSendBatch | DeferredVerb::WorkflowStartBatch => BATCH_REFUSALS,
        DeferredVerb::TaskSendBatchKeyed | DeferredVerb::WorkflowStartBatchKeyed => {
            BATCH_KEYED_REFUSALS
        }
        DeferredVerb::TaskRerun | DeferredVerb::WorkflowRerun => RERUN_REFUSALS,
        DeferredVerb::TaskRerunKeyed | DeferredVerb::WorkflowRerunKeyed => RERUN_KEYED_REFUSALS,
        DeferredVerb::Signal => SIGNAL_REFUSALS,
        DeferredVerb::SignalOrStart => SIGNAL_OR_START_REFUSALS,
    }
}

/// The applied answer `applied`, when the verb of the call answers it: a
/// call with no key never replays the run of a key.
///
/// Errors: the defect `HeldRefusalOutsideItsVerb` for a replay in the answer
/// of an unkeyed verb: the stored answer is wrong.
pub(super) fn applied_within_verb(
    verb: DeferredVerb,
    applied: AppliedCommandOutcome,
) -> Result<AppliedCommandOutcome, Failure> {
    let replays = match &applied {
        AppliedCommandOutcome::TaskKeyReplayed { .. }
        | AppliedCommandOutcome::WorkflowKeyReplayed { .. }
        | AppliedCommandOutcome::WorkflowRerunKeyReplayed { .. } => true,
        AppliedCommandOutcome::TaskBatchApplied { replayed_count, .. }
        | AppliedCommandOutcome::WorkflowBatchApplied { replayed_count, .. } => *replayed_count > 0,
        AppliedCommandOutcome::TaskSent { .. }
        | AppliedCommandOutcome::TaskRerunApplied { .. }
        | AppliedCommandOutcome::WorkflowStarted { .. }
        | AppliedCommandOutcome::WorkflowRerunApplied { .. }
        | AppliedCommandOutcome::SignalSent { .. }
        | AppliedCommandOutcome::RunStartedWithSignal { .. }
        | AppliedCommandOutcome::SignaledOpenRun { .. } => false,
    };
    match (replays, verb.keying()) {
        (true, Keying::Unkeyed) => Err(defect_of(ContractDefect::HeldRefusalOutsideItsVerb)),
        (true, Keying::Keyed) | (false, Keying::Keyed | Keying::Unkeyed) => Ok(applied),
    }
}

/// The class `kind` of a stored refusal, when the verb of the call answers
/// it.
///
/// Errors: the defect `HeldRefusalOutsideItsVerb` for a class that the verb
/// never answers: the stored answer is wrong.
pub(super) fn within_verb(verb: DeferredVerb, kind: RefusalKind) -> Result<RefusalKind, Failure> {
    match held_refusals(verb).contains(&kind.code()) {
        true => Ok(kind),
        false => Err(defect_of(ContractDefect::HeldRefusalOutsideItsVerb)),
    }
}

fn stored_corrupt(what: StoredWhat) -> Failure {
    defect(
        DefectCause::StoredValueCorrupt { what },
        CoreComponent::Conversion,
    )
}

fn batch_item(item_index: u32) -> Result<BatchIndex, Failure> {
    usize::try_from(item_index)
        .ok()
        .and_then(|index| BatchIndex::new(index).ok())
        .ok_or_else(|| stored_corrupt(StoredWhat::RowShape))
}

/// The key conflict of an item or of the call, with the run that holds the key.
fn key_conflict(
    kind: CallerCommandKind,
    item_index: u32,
    existing: RunId,
) -> Result<RefusalKind, Failure> {
    match is_batch(kind) {
        true => Ok(RefusalKind::BatchItemKeyConflict {
            item: batch_item(item_index)?,
            existing,
        }),
        false => Ok(RefusalKind::KeyConflict { existing }),
    }
}

/// The name and the capacity of the run limit `run_limit_id`.
async fn run_limit_of(
    pool: &CorePool,
    log: StatementLog,
    run_limit_id: i32,
) -> Result<(RegisteredName, u32), Failure> {
    let site = answer_site();
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &RUN_LIMIT_BY_ID, deadline)
        .await
        .map_err(|error| error.failure(&site))?;
    let rows = read_on(
        &mut connection,
        log,
        &RUN_LIMIT_BY_ID.bind().value(&run_limit_id).finish(),
        deadline,
    )
    .await
    .map_err(|error| error.failure(&site))?;
    let row = first_row(rows).ok_or_else(|| stored_corrupt(StoredWhat::RowShape))?;
    let name: String =
        column(&row, &RUN_LIMIT_BY_ID, "name").map_err(|error| error.failure(&site))?;
    let max_open: i32 =
        column(&row, &RUN_LIMIT_BY_ID, "max_open").map_err(|error| error.failure(&site))?;
    let name = RegisteredName::new(name).map_err(|_| stored_corrupt(StoredWhat::RowShape))?;
    let max_open = u32::try_from(max_open).map_err(|_| stored_corrupt(StoredWhat::RowShape))?;
    Ok((name, max_open))
}

/// The run limit that an item met, as the class of its call.
async fn limit_full(
    pool: &CorePool,
    log: StatementLog,
    kind: CallerCommandKind,
    item_index: u32,
    run_limit_id: i32,
) -> Result<RefusalKind, Failure> {
    let (limit, max_open) = run_limit_of(pool, log, run_limit_id).await?;
    match is_batch(kind) {
        true => Ok(RefusalKind::BatchItemRunLimitFull {
            item: batch_item(item_index)?,
            limit,
        }),
        false => Ok(RefusalKind::RunLimitFull { limit, max_open }),
    }
}

/// The definition of the run `run` that refused `call`, for the class
/// `RunOfAnotherDefinition`: the task of the source of a task rerun, else the
/// workflow of the run. A run that retention dropped since the refusal answers
/// as a read of it.
async fn another_definition(
    pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
    run: Uuid,
) -> Result<RefusalKind, Failure> {
    let (kind, name) = match names_task_runs(call.verb.kind()) {
        true => (NameKind::Task, task_name_of(pool, log, run).await?),
        false => (
            NameKind::Workflow,
            workflow_name_of(pool, log, call, run).await?,
        ),
    };
    let name = RegisteredName::new(name).map_err(|_| stored_corrupt(StoredWhat::RowShape))?;
    Ok(RefusalKind::RunOfAnotherDefinition {
        found: NamedTarget { kind, name },
    })
}

/// The name of the task of the task run `run`.
async fn task_name_of(pool: &CorePool, log: StatementLog, run: Uuid) -> Result<String, Failure> {
    let read = read_task_run_definition(pool, log, run)
        .await
        .map_err(|error| error.failure(&stored_answer_site()))?;
    match read {
        TaskReadOutcome::Found(name) => Ok(name),
        TaskReadOutcome::Absent { reason, .. } => Err(absent_source_failure(reason)),
    }
}

/// The name of the workflow of the workflow run `run`, which `call` names.
async fn workflow_name_of(
    pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
    run: Uuid,
) -> Result<String, Failure> {
    let entry = call
        .run_entries
        .iter()
        .find(|entry| entry.id() == run)
        .or(call.run_entries.first())
        .ok_or_else(|| stored_corrupt(StoredWhat::RowShape))?;
    let location = location_of_refused_run(pool, log, entry, run)
        .await
        .map_err(|error| error.failure(&stored_answer_site()))?;
    let facts = read_refused_run_facts(pool, log, location)
        .await
        .map_err(|error| error.failure(&stored_answer_site()))?;
    Ok(facts.workflow_name)
}

/// What the class of a stored refusal needs: nothing, or one read.
enum Stored {
    /// The class follows from the stored refusal alone.
    Ready(Result<RefusalKind, Failure>),
    /// The class needs the name and the capacity of a run limit.
    RunLimit { item_index: u32, run_limit_id: i32 },
    /// The class needs the definition of a run.
    OtherDefinition { target_id: Uuid },
    /// The class needs the facts of a refused signal.
    Signal(SignalRefusedAtApply),
}

fn defect_of(what: ContractDefect) -> Failure {
    defect(
        DefectCause::ContractBroken { what },
        CoreComponent::Conversion,
    )
}

/// Splits the stored refusal `refusal` of the call kind `kind` into the class
/// that it names alone, or the read that its class needs. Pure.
fn classify(kind: CallerCommandKind, refusal: CallRefusedAtApply) -> Stored {
    use RefusalKind as Kind;
    let ready = |class: RefusalKind| Stored::Ready(Ok(class));
    match refusal {
        CallRefusedAtApply::KeyConflict {
            item_index,
            existing_task_run_id,
            ..
        } => Stored::Ready(key_conflict(
            kind,
            item_index,
            RunId::Task(TaskRunId::new(existing_task_run_id)),
        )),
        CallRefusedAtApply::WorkflowKeyConflict {
            item_index,
            existing_workflow_run_id,
            ..
        } => Stored::Ready(key_conflict(
            kind,
            item_index,
            RunId::Workflow(WorkflowRunId::new(existing_workflow_run_id)),
        )),
        CallRefusedAtApply::RunLimitFull {
            item_index,
            run_limit_id,
            ..
        } => Stored::RunLimit {
            item_index,
            run_limit_id,
        },
        CallRefusedAtApply::IdRangeClosed { .. } => ready(Kind::IdRangeClosed),
        CallRefusedAtApply::TaskRunIdConflict { .. }
        | CallRefusedAtApply::WorkflowRunIdConflict { .. } => {
            Stored::Ready(Err(defect_of(ContractDefect::RunIdAlreadyExists)))
        }
        CallRefusedAtApply::DeployRefused { code, .. } => ready(Kind::ApplyRefused {
            cause: ApplyRefusedCause::Deploy(code),
        }),
        CallRefusedAtApply::InvalidCallRefused { code, .. } => ready(Kind::ApplyRefused {
            cause: ApplyRefusedCause::InvalidCall {
                code,
                field: CallField::Call,
            },
        }),
        CallRefusedAtApply::PayloadMalformed => {
            Stored::Ready(Err(defect_of(ContractDefect::HeldCommandPayloadMalformed)))
        }
        CallRefusedAtApply::RerunSourceCompleted { .. } => ready(Kind::RerunRefusedSourceCompleted),
        CallRefusedAtApply::RerunSourceNotEnded { .. } => ready(Kind::RerunRefusedSourceNotEnded),
        CallRefusedAtApply::RerunSourceIsChild {
            root_workflow_run_id,
        } => ready(Kind::RerunSourceIsChild {
            root: WorkflowRunId::new(root_workflow_run_id),
        }),
        CallRefusedAtApply::RunNotFound { .. } => ready(Kind::RunNotFound),
        CallRefusedAtApply::RunDroppedByRetention { .. } => ready(Kind::RunDroppedByRetention),
        CallRefusedAtApply::RunDroppedOutsideRetention { .. } => {
            ready(Kind::RunDroppedOutsideRetention)
        }
        CallRefusedAtApply::RunNotFoundMayStillCommit { .. } => {
            ready(Kind::RunNotFoundMayStillCommit)
        }
        CallRefusedAtApply::RunOfAnotherDefinition { target_id } => {
            Stored::OtherDefinition { target_id }
        }
        CallRefusedAtApply::ValueErased { .. } => ready(Kind::ValueErased),
        CallRefusedAtApply::Signal(refusal) => Stored::Signal(refusal),
    }
}

/// The class of a refusal that the apply of the call stored.
///
/// Errors: a [`Failure`] for a stored refusal that no v9 class holds (a
/// defect: the stored answer is wrong) or for a failed read of the fact that
/// the class needs (the name of a run limit, the definition of a run).
pub(crate) async fn stored_refusal_kind(
    pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
    refusal: CallRefusedAtApply,
) -> Result<RefusalKind, Failure> {
    match classify(call.verb.kind(), refusal) {
        Stored::Ready(class) => class,
        Stored::RunLimit {
            item_index,
            run_limit_id,
        } => limit_full(pool, log, call.verb.kind(), item_index, run_limit_id).await,
        Stored::OtherDefinition { target_id } => {
            another_definition(pool, log, call, target_id).await
        }
        Stored::Signal(refusal) => {
            let receiving = call
                .run_entries
                .first()
                .ok_or_else(|| stored_corrupt(StoredWhat::RowShape))?;
            signal_refusal_kind_of_stored(pool, log, &refusal, receiving, &stored_answer_site())
                .await
        }
    }
}

/// The ids of the runs of `call`, for the refusal `OutcomeUnknowable`.
fn run_ids_of(call: &DeferredCallRecord) -> Result<NonEmptyRunIds, Failure> {
    let task_runs = names_task_runs(call.verb.kind());
    let ids = call
        .run_entries
        .iter()
        .map(|entry| match task_runs {
            true => RunId::Task(TaskRunId::new(entry.id())),
            false => RunId::Workflow(WorkflowRunId::new(entry.id())),
        })
        .collect();
    NonEmptyRunIds::new(ids).map_err(|_| stored_corrupt(StoredWhat::RowShape))
}

/// The state or the refusal that `outcome` is.
async fn state_of(
    pool: &CorePool,
    log: StatementLog,
    call: &DeferredCallRecord,
    outcome: CallAnswerOutcome,
) -> Result<CallAnswerState, Failure> {
    match outcome {
        CallAnswerOutcome::Applied(applied) => Ok(CallAnswerState::Applied(applied_within_verb(
            call.verb, applied,
        )?)),
        CallAnswerOutcome::NotYetApplied => Ok(CallAnswerState::NotYetApplied),
        CallAnswerOutcome::NotCommittedYet => Ok(CallAnswerState::NotCommittedYet),
        CallAnswerOutcome::NotCommitted => Ok(CallAnswerState::NotCommitted),
        CallAnswerOutcome::RefusedAtApply(refusal) => {
            let kind = within_verb(
                call.verb,
                stored_refusal_kind(pool, log, call, refusal).await?,
            )?;
            Err(Failure::refused(
                kind,
                "the apply of the held call refused it",
            ))
        }
        CallAnswerOutcome::OutcomeUnknowable(reason) => Err(Failure::refused(
            RefusalKind::OutcomeUnknowable {
                run_ids: RunsToReconcile::Runs(run_ids_of(call)?),
            },
            &format!("the record of the held call is gone: {reason:?}"),
        )),
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for CallAnswer {}

impl CoreOperation for CallAnswer {
    const CALL: CallName = CallName::HeldAnswer;
    /// `CallAnswerError`: `Refused(CallApplyRefusal)`, `ApplyRefused`,
    /// `OutcomeUnknowable`, `DeployError`, `TransientError`.
    const REFUSALS: &'static [RefusalCode] = crate::refusal_set![
        &[
            RefusalCode::KeyConflict,
            RefusalCode::RunLimitFull,
            RefusalCode::RunNotFound,
            RefusalCode::RunDroppedByRetention,
            RefusalCode::RunDroppedOutsideRetention,
            RefusalCode::RunOfAnotherDefinition,
            RefusalCode::SignalRefusedWorkflowRunEnding,
            RefusalCode::RunAlreadyEnded,
            RefusalCode::SignalBufferFull,
            RefusalCode::SignalDedupKeyConflict,
            RefusalCode::KeyRunEnding,
            RefusalCode::KeyRunEndedInsideWindow,
            RefusalCode::KeyRunEndedKeyKeptForever,
            RefusalCode::BatchItemKeyConflict,
            RefusalCode::BatchItemRunLimitFull,
            RefusalCode::RerunRefusedSourceCompleted,
            RefusalCode::RerunRefusedSourceNotEnded,
            RefusalCode::RerunSourceIsChild,
            RefusalCode::IdRangeClosed,
            RefusalCode::RunNotFoundMayStillCommit,
            RefusalCode::ValueErased,
            RefusalCode::ApplyRefused,
            RefusalCode::OutcomeUnknowable,
        ],
        INVALID_CALL_CODES,
        DEPLOY_CODES,
        TRANSIENT_CODES,
    ];
    type Answer = CallAnswerState;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CallAnswerState> {
        Box::pin(async move {
            let site = answer_site();
            let pools = on.open_pools().map_err(|error| error.failure(&site))?;
            let log = on.statement_log();
            let outcome = match &self.source {
                CallAnswerSource::Perennial { expected_database } => {
                    call_answer_perennial(pools.main(), log, expected_database, &self.call).await
                }
                CallAnswerSource::App(separate) => {
                    let app_pool = separate.open_pool(&site)?;
                    let read = call_answer_outbox(
                        pools.main(),
                        &app_pool,
                        log,
                        &separate.outbox,
                        &self.call,
                    )
                    .await;
                    app_pool.close();
                    read
                }
            }
            .map_err(|error| error.failure(&site))?;
            state_of(pools.main(), log, &self.call, outcome).await
        })
    }
}
