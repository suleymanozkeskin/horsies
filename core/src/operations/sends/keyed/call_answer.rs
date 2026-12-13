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

use crate::broker::core_rows::{checkout_batch, column, first_row, query_on, StatementLog};
use crate::broker::outbox::{
    call_answer_horsies, call_answer_outbox, AppOutbox, AppliedCommandOutcome, CallAnswerOutcome,
    CallRefusedAtApply, CallerCommandKind, DeferredCallRecord, SignalRefusedAtApply,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::client::Connected;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::value_codec::ValueCodec;
use crate::db::{CorePool, ParameterType, TypedStatement};
use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
use crate::operations::sends::signals::{
    read_refused_run_facts, signal_refusal_kind_of_stored, stored_answer_site,
};
use crate::operations::{
    sealed, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture,
    StatementAccess,
};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    ApplyRefusedCause, BatchIndex, BatchItemCause, CallField, ContractDefect, CoreComponent,
    DefectCause, Failure, NameKind, NamedTarget, NonEmptyRunIds, RefusalCode, RefusalKind,
    RefusalOf, RegisteredName, RunId, RunsToReconcile, StoredWhat, SubjectTarget, TaskRunId,
    WorkflowRunId,
};

/// The name and the capacity of the run limit with the id `$1`.
static RUN_LIMIT_BY_ID: TypedStatement = TypedStatement::new(
    "call_answer_run_limit_by_id",
    "SELECT name, max_open FROM horsies.horsies_run_limits WHERE run_limit_id = $1",
    &[ParameterType::Int4],
);

/// Where the call was deferred, and what the answer reads for it.
#[derive(Clone)]
pub enum CallAnswerSource {
    /// The call was made on the horsies database. `expected_database` is the
    /// name that the client gives its app database; the call must name it.
    Horsies { expected_database: AppDatabaseName },
    /// The call was deferred into the outbox of a separate app database. The
    /// build of the call opens `pool` on that database from the declaration
    /// of the client; the answer closes it after the read.
    App {
        outbox: AppOutbox,
        pool: Arc<CorePool>,
    },
}

impl std::fmt::Debug for CallAnswerSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Horsies { expected_database } => formatter
                .debug_struct("Horsies")
                .field("expected_database", expected_database)
                .finish(),
            Self::App { outbox, .. } => formatter
                .debug_struct("App")
                .field("outbox", outbox)
                .finish_non_exhaustive(),
        }
    }
}

/// The state of a deferred call that `call_answer` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallAnswerState {
    /// The call committed and was applied; this is its own answer.
    Applied(AppliedCommandOutcome),
    /// The call committed in the caller's transaction; horsies has not
    /// applied it yet.
    NotYetApplied,
    /// No record of the call yet, and its id can still commit: the caller's
    /// transaction may still be open.
    NotCommittedYet,
    /// The caller's transaction rolled back. The call never applies.
    NotCommitted,
}

/// The answer of the deferred call `call`.
#[derive(Debug, Clone)]
pub struct CallAnswer {
    pub call: DeferredCallRecord,
    pub source: CallAnswerSource,
}

fn answer_site() -> CallSite {
    CallSite {
        call: CallName::CallAnswer,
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
        true => Ok(RefusalKind::BatchItemRefused {
            item: batch_item(item_index)?,
            cause: BatchItemCause::KeyConflict { existing },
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
    let rows = query_on(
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

/// The definition of the workflow run `run` of `call`, for the class
/// `RunOfAnotherDefinition`. A run that retention dropped since the refusal
/// answers as the facts read answers it.
async fn another_definition(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    call: &DeferredCallRecord,
    run: Uuid,
) -> Result<RefusalKind, Failure> {
    let class = call
        .run_entries
        .iter()
        .find(|(id, _)| *id == run)
        .or(call.run_entries.first())
        .map(|(_, class)| *class)
        .ok_or_else(|| stored_corrupt(StoredWhat::RowShape))?;
    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: class,
    };
    let facts = read_refused_run_facts(pool, log, codec, location)
        .await
        .map_err(|error| error.failure(&stored_answer_site()))?;
    let name = RegisteredName::new(facts.workflow_name)
        .map_err(|_| stored_corrupt(StoredWhat::RowShape))?;
    Ok(RefusalKind::RunOfAnotherDefinition {
        found: NamedTarget {
            kind: NameKind::Workflow,
            name,
        },
    })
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
        CallRefusedAtApply::IdRangeClosed { .. } => ready(RefusalKind::IdRangeClosed),
        CallRefusedAtApply::TaskRunIdConflict { .. }
        | CallRefusedAtApply::WorkflowRunIdConflict { .. } => {
            Stored::Ready(Err(defect_of(ContractDefect::RunIdAlreadyExists)))
        }
        CallRefusedAtApply::DeployRefused { code, .. } => ready(RefusalKind::ApplyRefused {
            cause: ApplyRefusedCause::Deploy(code),
        }),
        CallRefusedAtApply::InvalidCallRefused { code, .. } => ready(RefusalKind::ApplyRefused {
            cause: ApplyRefusedCause::InvalidCall {
                code,
                field: CallField::Call,
            },
        }),
        CallRefusedAtApply::PayloadMalformed => {
            Stored::Ready(Err(defect_of(ContractDefect::HeldCommandPayloadMalformed)))
        }
        CallRefusedAtApply::RerunSourceCompleted { .. } => {
            ready(RefusalKind::RerunRefusedSourceCompleted)
        }
        CallRefusedAtApply::RerunSourceNotEnded { .. } => {
            ready(RefusalKind::RerunRefusedSourceNotEnded)
        }
        CallRefusedAtApply::RunNotFound { .. } => ready(RefusalKind::RunNotFound),
        CallRefusedAtApply::RunDroppedByRetention { .. } => {
            ready(RefusalKind::RunDroppedByRetention)
        }
        CallRefusedAtApply::RunNotFoundMayStillCommit { .. } => {
            ready(RefusalKind::RunNotFoundMayStillCommit)
        }
        CallRefusedAtApply::RunOfAnotherDefinition { target_id } => {
            Stored::OtherDefinition { target_id }
        }
        CallRefusedAtApply::ValueErased { .. } => ready(RefusalKind::ValueErased),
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
    codec: Option<&dyn ValueCodec>,
    call: &DeferredCallRecord,
    refusal: CallRefusedAtApply,
) -> Result<RefusalKind, Failure> {
    match classify(call.kind, refusal) {
        Stored::Ready(class) => class,
        Stored::RunLimit {
            item_index,
            run_limit_id,
        } => limit_full(pool, log, call.kind, item_index, run_limit_id).await,
        Stored::OtherDefinition { target_id } => {
            another_definition(pool, log, codec, call, target_id).await
        }
        Stored::Signal(refusal) => {
            let receiving_class = call
                .run_entries
                .first()
                .map(|(_, class)| *class)
                .ok_or_else(|| stored_corrupt(StoredWhat::RowShape))?;
            signal_refusal_kind_of_stored(
                pool,
                log,
                codec,
                &refusal,
                receiving_class,
                &stored_answer_site(),
            )
            .await
        }
    }
}

/// The ids of the runs of `call`, for the refusal `OutcomeUnknowable`.
fn run_ids_of(call: &DeferredCallRecord) -> Result<NonEmptyRunIds, Failure> {
    let task_runs = names_task_runs(call.kind);
    let ids = call
        .run_entries
        .iter()
        .map(|(id, _)| match task_runs {
            true => RunId::Task(TaskRunId::new(*id)),
            false => RunId::Workflow(WorkflowRunId::new(*id)),
        })
        .collect();
    NonEmptyRunIds::new(ids).map_err(|_| stored_corrupt(StoredWhat::RowShape))
}

/// The state or the refusal that `outcome` is.
async fn state_of(
    pool: &CorePool,
    log: StatementLog,
    codec: Option<&dyn ValueCodec>,
    call: &DeferredCallRecord,
    outcome: CallAnswerOutcome,
) -> Result<CallAnswerState, Failure> {
    match outcome {
        CallAnswerOutcome::Applied(applied) => Ok(CallAnswerState::Applied(applied)),
        CallAnswerOutcome::NotYetApplied => Ok(CallAnswerState::NotYetApplied),
        CallAnswerOutcome::NotCommittedYet => Ok(CallAnswerState::NotCommittedYet),
        CallAnswerOutcome::NotCommitted => Ok(CallAnswerState::NotCommitted),
        CallAnswerOutcome::RefusedAtApply(refusal) => {
            let kind = stored_refusal_kind(pool, log, codec, call, refusal).await?;
            Err(Failure::refused(
                kind,
                "the apply of the deferred call refused it",
            ))
        }
        CallAnswerOutcome::OutcomeUnknowable(reason) => Err(Failure::refused(
            RefusalKind::OutcomeUnknowable {
                run_ids: RunsToReconcile::Runs(run_ids_of(call)?),
            },
            &format!("the record of the deferred call is gone: {reason:?}"),
        )),
    }
}

impl sealed::Sealed for CallAnswer {}

impl CoreOperation for CallAnswer {
    const CALL: CallName = CallName::CallAnswer;
    /// `CallAnswerError`: `Refused(CallApplyRefusal)`, `ApplyRefused`,
    /// `OutcomeUnknowable`, `DeployError`, `TransientError`.
    const REFUSALS: &'static [RefusalCode] = crate::refusal_set![
        &[
            RefusalCode::KeyConflict,
            RefusalCode::RunLimitFull,
            RefusalCode::RunNotFound,
            RefusalCode::RunDroppedByRetention,
            RefusalCode::RunOfAnotherDefinition,
            RefusalCode::SignalRefusedWorkflowRunEnding,
            RefusalCode::SignalRefusedWorkflowRunEnded,
            RefusalCode::SignalBufferFull,
            RefusalCode::SignalDedupKeyConflict,
            RefusalCode::KeyRunEnding,
            RefusalCode::KeyRunEndedInsideWindow,
            RefusalCode::KeyRunEndedKeyKeptForever,
            RefusalCode::BatchItemRefused,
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
                CallAnswerSource::Horsies { expected_database } => {
                    call_answer_horsies(pools.main(), log, expected_database, &self.call).await
                }
                CallAnswerSource::App { outbox, pool } => {
                    let read =
                        call_answer_outbox(pools.main(), pool, log, outbox, &self.call).await;
                    pool.close();
                    read
                }
            }
            .map_err(|error| error.failure(&site))?;
            state_of(
                pools.main(),
                log,
                Some(on.codec().as_ref()),
                &self.call,
                outcome,
            )
            .await
        })
    }
}
