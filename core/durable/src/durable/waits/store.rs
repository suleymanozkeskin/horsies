//! The rows of a wait step: the open step with its open wait row, the answer
//! (the step compare-and-swap, the outcome row, the open wait delete, the
//! waiter rows delete, a consumed signal with its event), the member reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::durable::frontier::LeafNames;
use crate::durable::journal_state::StoredChangeAnswer;
use crate::durable::recorded_calls::{
    locate_workflow_target_in, LocatedWorkflowTarget, WorkflowRunTarget,
};
use crate::durable::replay::StoredSignal;
use crate::durable::resolved_signal_event_at;
use crate::durable::waits::answers::delete_member_answers_in_tx;
use crate::durable::waits::observe_members::{resolve_observe_member, WaitingStep};
use crate::durable::waits::target_runs::OtherRuns;
use crate::durable::waits::{
    ArrivalKind, ChangeOfMember, SignalArrival, StoredMember, StoredMembers, StoredWaitKind,
    WaitAnswerDraft, WaitMember, WaitPlan,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::WorkflowEventKind;
use perennial_core_model::core::declarations::RESERVED_END_REQUEST_SIGNAL;
use perennial_core_store::broker::claims::is_undefined_table;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{
    column, execute_in, first_row, query_in, query_unnamed_in, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::change_waiters::{
    delete_waiter_rows_of_step_in_tx, hold_watched_task_runs_in, read_change_fact_in_tx,
    ChangeMemberRefusal, MemberFactRead, SeenToken, WatchedFact, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::quarantine::{QuarantineDetail, UnreadableRecord};
use perennial_core_store::workflow_engine::run_events::{
    insert_durable_workflow_event_in, DurableWorkflowEvent,
};
use perennial_core_store::workflow_engine::signals::matching::{
    open_wait_kind, OpenSignalWait, SignalMember,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_match_key, read_reply_fact_in_tx, ReplyFact, SentSignalRef, SignalMatchKey,
    WorkflowRunLeaves,
};
use perennial_core_store::workflow_engine::step_events::record_durable_step_change_in;
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};

static INSERT_OPEN_WAIT_ROW: TypedStatement = TypedStatement::new(
    "durable_waits_insert_open_wait",
    "INSERT INTO perennial.perennial_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind) \
     VALUES ($1, $2, $3, $4)",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
    ],
);

static DELETE_OPEN_WAIT_ROW: TypedStatement = TypedStatement::new(
    "durable_waits_delete_open_wait",
    "DELETE FROM perennial.perennial_workflow_run_open_waits WHERE workflow_run_id = $1 AND step_seq = $2",
    &[ParameterType::Uuid, ParameterType::Int4],
);

/// Deletes the signal items of the run. Their signals stay in the buffer.
static DELETE_SIGNAL_ITEMS: TypedStatement = TypedStatement::new(
    "durable_waits_delete_signal_items",
    "DELETE FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1 AND kind = 2",
    &[ParameterType::Uuid],
);

/// One change item (kind 5) of the run `$1` for each other-run member, in
/// member order: `$2` its other run, `$3` its fact kind.
static INSERT_ITEM_OF_EACH_MEMBER: TypedStatement = TypedStatement::new(
    "durable_waits_insert_member_items",
    "INSERT INTO perennial.perennial_workflow_run_inbox ( \
         workflow_run_id, seq, other_run_id, signal_seq, step_seq, \
         kind, outcome_kind, command, fact_kind, ending_task_policy \
     ) \
     SELECT $1, nextval('perennial.perennial_workflow_run_inbox_seq'), m.other_run_id, NULL, NULL, \
            5::smallint, NULL, NULL, m.fact_kind, NULL \
     FROM ( \
         SELECT t.other_run_id, t.fact_kind \
         FROM unnest($2::uuid[], $3::smallint[]) WITH ORDINALITY \
              AS t(other_run_id, fact_kind, member) \
         ORDER BY t.member \
     ) AS m",
    &[
        ParameterType::Uuid,
        ParameterType::UuidArray,
        ParameterType::Int2Array,
    ],
);

static LOOKUP_SIGNAL_NAME_ID: TypedStatement = TypedStatement::new(
    "durable_waits_lookup_signal_name",
    "SELECT signal_name_id FROM perennial.perennial_signal_names WHERE workflow_id = $1 AND name = $2",
    &[ParameterType::Int4, ParameterType::Text],
);

/// The step kind code of a wait.
pub(super) const fn step_kind_code(kind: StoredWaitKind) -> i16 {
    durable_step_kind(kind).to_db_code()
}

/// The step kind of a wait.
pub(super) const fn durable_step_kind(kind: StoredWaitKind) -> DurableStepKind {
    match kind {
        StoredWaitKind::First => DurableStepKind::WaitFirst,
        StoredWaitKind::All => DurableStepKind::WaitAll,
    }
}

/// The signals leaves of a durable run, as the signal paths name them.
pub(super) fn run_leaves(leaves: &LeafNames) -> WorkflowRunLeaves {
    WorkflowRunLeaves {
        task_ends: leaves.task_ends_leaf.clone(),
        run: leaves.run_leaf.clone(),
        steps: leaves.steps_leaf.clone(),
        outcomes: leaves.outcomes_leaf.clone(),
        signals: leaves.signals_leaf.clone(),
        replies: leaves.replies_leaf.clone(),
        events: leaves.events_leaf.clone(),
        published: leaves.published_leaf.clone(),
        wake_ups: leaves.wake_ups_leaf.clone(),
    }
}

/// Resolves the signal names and the other-run members inside the open
/// transaction: from the bulk read of `of`, else with reads for each member. A
/// member that is refused becomes `StoredMember::AbsentChange`: its answer is
/// recorded at once. Each signal name is looked up once.
pub(super) async fn resolve_stored_members(
    tx: &mut Transaction<'_>,
    of: WaitingStep<'_>,
    workflow_id: i32,
    plan: &WaitPlan,
    deadline: WorkDeadline,
) -> Result<StoredMembers, crate::durable::DurableBodyError> {
    use super::{ChangeOfMemberRequest, WaitMemberRequest};
    let log = of.log;
    let mut name_ids: HashMap<String, i32> = HashMap::new();
    let mut members = Vec::with_capacity(plan.members.len());
    for member in &plan.members {
        members.push(match member {
            WaitMemberRequest::Step(handle) => StoredMember::Step {
                step_seq: handle.step_seq,
            },
            WaitMemberRequest::Signal(arrival) => {
                resolve_arrival(tx, log, workflow_id, arrival, &mut name_ids, deadline).await?
            }
            WaitMemberRequest::Change(ChangeOfMemberRequest::Observe { watched, after }) => {
                resolve_observe_member(tx, of, watched, *after, deadline).await?
            }
            WaitMemberRequest::Change(ChangeOfMemberRequest::Reply {
                receiver,
                dedup_digest,
            }) => {
                let other_runs = of.other_runs;
                resolve_reply_member(tx, log, other_runs, *receiver, *dedup_digest, deadline)
                    .await?
            }
        });
    }
    Ok(StoredMembers {
        kind: plan.kind,
        members,
        main_members: plan.main_members,
    })
}

pub(super) fn change_refusal_of_workflow_absence(
    reason: perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason,
) -> perennial_core_store::workflow_engine::change_waiters::ChangeMemberRefusal {
    use perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason;
    use perennial_core_store::workflow_engine::change_waiters::ChangeMemberRefusal;
    match reason {
        WorkflowAbsenceReason::RunNotFound => ChangeMemberRefusal::RunNotFound,
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            ChangeMemberRefusal::RunNotFoundMayStillCommit
        }
        WorkflowAbsenceReason::RunDroppedByRetention => ChangeMemberRefusal::RunDroppedByRetention,
        WorkflowAbsenceReason::RunDroppedOutsideRetention => {
            ChangeMemberRefusal::RunDroppedOutsideRetention
        }
    }
}

pub(super) fn change_refusal_of_task_absence(
    reason: perennial_core_store::history::reads::TaskAbsenceReason,
) -> perennial_core_store::workflow_engine::change_waiters::ChangeMemberRefusal {
    use perennial_core_store::history::reads::TaskAbsenceReason;
    use perennial_core_store::workflow_engine::change_waiters::ChangeMemberRefusal;
    match reason {
        TaskAbsenceReason::RunNotFound => ChangeMemberRefusal::RunNotFound,
        TaskAbsenceReason::RunNotFoundMayStillCommit => {
            ChangeMemberRefusal::RunNotFoundMayStillCommit
        }
        TaskAbsenceReason::RunDroppedByRetention => ChangeMemberRefusal::RunDroppedByRetention,
        TaskAbsenceReason::RunDroppedOutsideRetention => {
            ChangeMemberRefusal::RunDroppedOutsideRetention
        }
    }
}

/// The place of the workflow run `run`: from `other_runs`, else from a read of
/// its own.
async fn place_of_workflow_run(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    other_runs: &OtherRuns,
    run: WorkflowRunTarget,
    deadline: WorkDeadline,
) -> Result<LocatedWorkflowTarget, crate::durable::DurableBodyError> {
    let read = match run {
        WorkflowRunTarget::Known(_) => None,
        WorkflowRunTarget::NotKnown(id) => other_runs.workflow_target(id),
    };
    match read {
        Some(place) => Ok(place),
        None => locate_workflow_target_in(tx, log, run, deadline).await,
    }
}

async fn resolve_reply_member(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    other_runs: &OtherRuns,
    receiver: WorkflowRunTarget,
    dedup_digest: Uuid,
    deadline: WorkDeadline,
) -> Result<StoredMember, crate::durable::DurableBodyError> {
    match place_of_workflow_run(tx, log, other_runs, receiver, deadline).await? {
        LocatedWorkflowTarget::Located(loc) => Ok(StoredMember::Reply(SentSignalRef {
            receiver: loc,
            dedup_digest,
        })),
        LocatedWorkflowTarget::NotFoundAnywhere(reason) => Ok(StoredMember::AbsentChange {
            target_id: receiver.workflow_run_id(),
            fact_code: 1,
            value_name_id: 0,
            reason: change_refusal_of_workflow_absence(reason),
        }),
    }
}

/// The stored form of a signal member. `name_ids` holds the ids of the names
/// that this call looked up.
async fn resolve_arrival(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_id: i32,
    arrival: &SignalArrival,
    name_ids: &mut HashMap<String, i32>,
    deadline: WorkDeadline,
) -> Result<StoredMember, crate::durable::DurableBodyError> {
    use crate::durable::{DurableBodyError, InvalidDurableCall};
    let (name, match_key, kind) = match arrival {
        SignalArrival::Declared { name, match_key } => {
            (name.as_str(), match_key.clone(), ArrivalKind::Declared)
        }
        SignalArrival::EndRequest => (
            RESERVED_END_REQUEST_SIGNAL,
            SignalMatchKey::NoKey,
            ArrivalKind::EndRequest,
        ),
    };
    let key = prepare_match_key(match_key)
        .map_err(|err| DurableBodyError::InvalidCall(InvalidDurableCall::SignalRefused(err)))?;
    let name_id = match name_ids.get(name) {
        Some(name_id) => *name_id,
        None => {
            let statement = LOOKUP_SIGNAL_NAME_ID
                .bind()
                .value(&workflow_id)
                .value(&name)
                .finish();
            let rows = query_in(tx, log, &statement, deadline).await?;
            let Some(row) = first_row(rows) else {
                return Err(DurableBodyError::InvalidCall(
                    InvalidDurableCall::SignalMemberNotDeclared {
                        name: name.to_owned(),
                    },
                ));
            };
            let name_id: i32 = column(&row, &LOOKUP_SIGNAL_NAME_ID, "signal_name_id")?;
            let _first = name_ids.insert(name.to_owned(), name_id);
            name_id
        }
    };
    Ok(StoredMember::Signal {
        name_id,
        match_key_digest: key.digest(),
        arrival: kind,
    })
}

/// The columns of a wait step's member lists.
struct MemberColumns {
    signal_name_ids: Option<Vec<i32>>,
    signal_match_key_digests: Option<Vec<Option<Uuid>>>,
    wait_member_step_seqs: Option<Vec<i32>>,
    change_target_ids: Option<Vec<Uuid>>,
    change_fact_kinds: Option<Vec<i16>>,
    change_value_name_ids: Option<Vec<i32>>,
}

fn member_columns(stored: &StoredMembers) -> MemberColumns {
    let mut names = Vec::new();
    let mut keys = Vec::new();
    let mut work = Vec::new();
    let mut targets = Vec::new();
    let mut facts = Vec::new();
    let mut values = Vec::new();
    for member in &stored.members {
        match member {
            StoredMember::Step { step_seq } => work.push(*step_seq),
            StoredMember::Signal {
                name_id,
                match_key_digest,
                ..
            } => {
                names.push(*name_id);
                keys.push(*match_key_digest);
            }
            StoredMember::Observe { watched, .. } => {
                targets.push(watched.target_id());
                facts.push(watched.fact_code());
                values.push(watched.value_name_id());
            }
            StoredMember::Reply(sent) => {
                let receiver_end = WatchedFact::WorkflowRun {
                    run: sent.receiver,
                    fact: WorkflowRunFact::End,
                };
                targets.push(receiver_end.target_id());
                facts.push(receiver_end.fact_code());
                values.push(receiver_end.value_name_id());
            }
            StoredMember::AbsentChange {
                target_id,
                fact_code,
                value_name_id,
                ..
            } => {
                targets.push(*target_id);
                facts.push(*fact_code);
                values.push(*value_name_id);
            }
        }
    }
    let some = |list_is_empty: bool| !list_is_empty;
    MemberColumns {
        signal_match_key_digests: some(keys.is_empty()).then_some(keys),
        signal_name_ids: some(names.is_empty()).then_some(names),
        wait_member_step_seqs: some(work.is_empty()).then_some(work),
        change_fact_kinds: some(facts.is_empty()).then_some(facts),
        change_value_name_ids: some(values.is_empty()).then_some(values),
        change_target_ids: some(targets.is_empty()).then_some(targets),
    }
}

/// A wait step that opens.
pub(super) struct OpenWaitStep<'a> {
    pub run: WorkflowRunLocation,
    pub step_seq: i32,
    pub segment: i32,
    pub input_digest: Uuid,
    pub started_at: DateTime<Utc>,
    pub due_at: Option<DateTime<Utc>>,
    pub stored: &'a StoredMembers,
    /// A wait for all: the members that have not answered.
    pub remaining_members: Option<i32>,
    /// The span of the wake-up that opens the wait, which the row of the step
    /// stores.
    pub wake_up_span_id: i64,
}

/// The parameter types of the insert of an open wait step, in the order of its
/// parameters: the last one is the span of the wake-up.
const OPEN_WAIT_STEP_TYPES: [ParameterType; 17] = [
    ParameterType::Uuid,
    ParameterType::Int4,
    ParameterType::Int2,
    ParameterType::Int2,
    ParameterType::Int4,
    ParameterType::Uuid,
    ParameterType::Timestamptz,
    ParameterType::Timestamptz,
    ParameterType::Int4Array,
    ParameterType::UuidArray,
    ParameterType::Int4Array,
    ParameterType::UuidArray,
    ParameterType::Int2Array,
    ParameterType::Int4Array,
    ParameterType::Int4,
    ParameterType::Bytea,
    ParameterType::Int8,
];

/// Inserts the wait step (state 3) and its open wait row.
pub(super) async fn insert_open_wait_step_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    step: &OpenWaitStep<'_>,
    deadline: WorkDeadline,
) -> Result<(), crate::durable::DurableBodyError> {
    let columns = member_columns(step.stored);
    let static_input = step.stored.encode();
    let kind = step_kind_code(step.stored.kind);
    let sql = format!(
        "INSERT INTO perennial.{} ( \
             workflow_run_id, step_seq, retention_class_id, span_id, kind, state, segment, input_digest, \
             started_at, recorded_at, due_at, signal_name_ids, signal_match_key_digests, wait_member_step_seqs, \
             change_target_ids, change_fact_kinds, change_value_name_ids, remaining_members, \
             static_input, wake_up_span_id \
         ) VALUES ($1, $2, $3, perennial.perennial_step_span_id($1, $2), $4, 3::smallint, $5, $6, $7, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
        leaves.steps_leaf
    );
    query_unnamed_in(
        tx,
        log,
        "durable_waits_insert_open_step",
        &sql,
        &OPEN_WAIT_STEP_TYPES,
        &[
            &step.run.workflow_run_id,
            &step.step_seq,
            &step.run.retention_class_id,
            &kind,
            &step.segment,
            &step.input_digest,
            &step.started_at,
            &step.due_at,
            &columns.signal_name_ids,
            &columns.signal_match_key_digests,
            &columns.wait_member_step_seqs,
            &columns.change_target_ids,
            &columns.change_fact_kinds,
            &columns.change_value_name_ids,
            &step.remaining_members,
            &static_input,
            &step.wake_up_span_id,
        ],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let open = INSERT_OPEN_WAIT_ROW
        .bind()
        .value(&step.run.workflow_run_id)
        .value(&step.due_at)
        .value(&step.step_seq)
        .value(&kind)
        .finish();
    let _inserted = query_in(tx, log, &open, deadline)
        .await
        .map_err(BrokerError::from)?;
    Ok(())
}

/// Gives the run one change item for each other-run member of its new wait, in
/// member order, after the items that are there. The signal items go away: a
/// signal that was in the buffer at the call comes after the members, as the
/// signals with no item do. The caller holds lock X of the run.
///
/// Errors: a failed statement.
pub(super) async fn give_each_member_its_item_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    stored: &StoredMembers,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let delete = DELETE_SIGNAL_ITEMS.bind().value(&workflow_run_id).finish();
    let _deleted = execute_in(tx, log, &delete, deadline).await?;
    let columns = member_columns(stored);
    let insert = INSERT_ITEM_OF_EACH_MEMBER
        .bind()
        .value(&workflow_run_id)
        .value(&columns.change_target_ids)
        .value(&columns.change_fact_kinds)
        .finish();
    let _inserted = execute_in(tx, log, &insert, deadline).await?;
    Ok(())
}

/// The answer of a wait step as its outcome row holds it. It is made before the
/// first write of the answer, so an answer that does not fit its record writes
/// nothing.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum WaitOutcomeValue {
    /// The wait took this signal: the row names it and has no envelope.
    TakenSignal { signal_seq: i64 },
    /// The framed answer, which the row holds as its envelope.
    Framed(Vec<u8>),
}

impl WaitOutcomeValue {
    /// The stored form of `draft`, the answer of the wait step `step_seq`. Pure.
    ///
    /// Errors: the answer does not fit its record; the detail of the run's
    /// quarantine names the step and the bound.
    pub fn of(draft: &WaitAnswerDraft, step_seq: i32) -> Result<Self, QuarantineDetail> {
        match draft {
            WaitAnswerDraft::Signal { signal_seq, .. } => Ok(Self::TakenSignal {
                signal_seq: *signal_seq,
            }),
            WaitAnswerDraft::Recorded(answer) => answer
                .encode()
                .map(Self::Framed)
                .map_err(|cause| answer_not_storable(step_seq, &cause)),
        }
    }
}

/// The quarantine of a run whose wait step `step_seq` has an answer that does
/// not fit its record: `cause` names the size and the bound. Pure.
pub(super) fn answer_not_storable(step_seq: i32, cause: &str) -> QuarantineDetail {
    QuarantineDetail::record_unreadable(
        UnreadableRecord::WaitAnswer,
        &format!("the answer of wait step {step_seq} does not fit its record: {cause}"),
    )
}

/// The answer write of one wait step.
pub(super) struct WaitAnswerWrite<'a> {
    pub run: WorkflowRunLocation,
    /// The claim generation of the wake-up that writes the answer.
    pub wake_up_generation: i64,
    pub kind: StoredWaitKind,
    pub step_seq: i32,
    pub ended_at: DateTime<Utc>,
    pub ended_rank: i32,
    pub answer: &'a WaitOutcomeValue,
    /// A wait for all that every member answered: its remaining count becomes 0.
    pub all_members_answered: bool,
}

/// Records the answer of an open wait: the step 3 -> 4, its outcome row, the
/// open wait row, the stored member answers and the waiter rows deleted, and a
/// taken signal consumed with its event "signal consumed" (kind 11).
///
/// Answers the stored values of the signal that the wait took; `None` when the answer is
/// no signal. [`LeafAnswer::LeafGone`]: the leaf of the outcomes is gone. `tx` holds
/// writes then, so its owner rolls it back.
///
/// Errors: a statement failed, or the wait was not open.
pub(super) async fn write_wait_answer_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    write: &WaitAnswerWrite<'_>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<Option<StoredSignal>>, BrokerError> {
    tx.watch_spans(write.run.workflow_run_id, write.run.retention_class_id);
    let step_sql = format!(
        "UPDATE perennial.{} SET state = 4::smallint, ended_at = $4, ended_rank = $5, \
             remaining_members = CASE WHEN $6 THEN 0 ELSE remaining_members END \
         WHERE workflow_run_id = $1 AND step_seq = $2 AND retention_class_id = $3 AND state = 3 \
         RETURNING step_seq",
        leaves.steps_leaf
    );
    let changed = query_unnamed_in(
        tx,
        log,
        "durable_waits_end_step",
        &step_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Bool,
        ],
        &[
            &write.run.workflow_run_id,
            &write.step_seq,
            &write.run.retention_class_id,
            &write.ended_at,
            &write.ended_rank,
            &write.all_members_answered,
        ],
        deadline,
    )
    .await?;
    if changed.is_empty() {
        return Err(ContractBreach::impossible(
            format!(
                "wait step {} of workflow run {}",
                write.step_seq, write.run.workflow_run_id
            ),
            "it was not open at its answer",
        )
        .into());
    }
    record_wait_ended_in(tx, log, leaves, write, deadline).await?;
    let insert = insert_wait_outcome(tx, log, leaves, write, deadline);
    let LeafAnswer::Answered(()) = insert.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    delete_rows_of_open_wait_in(tx, log, write, deadline).await?;
    let taken = match write.answer {
        WaitOutcomeValue::TakenSignal { signal_seq } => {
            Some(consume_signal(tx, log, leaves, write, *signal_seq, deadline).await?)
        }
        WaitOutcomeValue::Framed(_) => None,
    };
    Ok(LeafAnswer::Answered(taken))
}

/// Deletes what the wait of `write` had while it was open: its open wait row, the stored
/// answers of its members and its waiter rows.
///
/// Errors: a statement failed.
async fn delete_rows_of_open_wait_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    write: &WaitAnswerWrite<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (run_id, step_seq) = (write.run.workflow_run_id, write.step_seq);
    let open = DELETE_OPEN_WAIT_ROW
        .bind()
        .value(&run_id)
        .value(&step_seq)
        .finish();
    let _deleted = query_in(tx, log, &open, deadline).await?;
    delete_member_answers_in_tx(tx, log, run_id, &[step_seq], deadline).await?;
    delete_waiter_rows_of_step_in_tx(tx, log, run_id, step_seq, deadline).await
}

/// Writes the step change event of the end of the wait step of `write`.
async fn record_wait_ended_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    write: &WaitAnswerWrite<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    record_durable_step_change_in(
        tx,
        log,
        leaves.step_event_scope_of(write.run, write.wake_up_generation),
        durable_step_kind(write.kind),
        write.step_seq,
        DurableStepState::Succeeded,
        write.ended_at,
        deadline,
    )
    .await
}

/// Inserts the outcome of the wait step of `write`. [`LeafAnswer::LeafGone`]: the leaf
/// of the outcomes is gone.
///
/// Errors: the statement failed.
async fn insert_wait_outcome(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    write: &WaitAnswerWrite<'_>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<()>, BrokerError> {
    let (signal_seq, envelope): (Option<i64>, Option<&[u8]>) = match write.answer {
        WaitOutcomeValue::TakenSignal { signal_seq } => (Some(*signal_seq), None),
        WaitOutcomeValue::Framed(envelope) => (None, Some(envelope.as_slice())),
    };
    let sql = format!(
        "INSERT INTO perennial.{} ( \
             workflow_run_id, recorded_at, signal_seq, step_seq, error_code_id, outcome_kind, \
             retention_class_id, envelope \
         ) VALUES ($1, $2, $3, $4, NULL, 1::smallint, $5, $6)",
        leaves.outcomes_leaf
    );
    let inserted = query_unnamed_in(
        tx,
        log,
        "durable_waits_insert_outcome",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int8,
            ParameterType::Int4,
            ParameterType::Int2,
            ParameterType::Bytea,
        ],
        &[
            &write.run.workflow_run_id,
            &write.ended_at,
            &signal_seq,
            &write.step_seq,
            &write.run.retention_class_id,
            &envelope,
        ],
        deadline,
    )
    .await;
    match inserted {
        Ok(_no_rows) => Ok(LeafAnswer::Answered(())),
        // The leaf of the outcomes is gone: the wait gets no answer.
        Err(err) if is_undefined_table(&err) => Ok(LeafAnswer::LeafGone),
        Err(err) => Err(BrokerError::Statement(err)),
    }
}

const CONSUME_SIGNAL: &str = "durable_waits_consume_signal";

/// Marks the signal as taken by the wait step of `write`, writes the event, and answers the
/// stored values of the signal: the call that waits needs them, and reads nothing for them.
async fn consume_signal(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    leaves: &LeafNames,
    write: &WaitAnswerWrite<'_>,
    signal_seq: i64,
    deadline: WorkDeadline,
) -> Result<StoredSignal, BrokerError> {
    let sql = format!(
        "UPDATE perennial.{} s SET consumed_by_step_seq = $4 \
         FROM perennial.perennial_signal_names n \
         WHERE s.workflow_run_id = $1 AND s.signal_seq = $2 AND s.retention_class_id = $3 \
           AND s.consumed_by_step_seq IS NULL AND n.signal_name_id = s.signal_name_id \
         RETURNING s.signal_name_id, n.name, s.payload, s.match_key_text, s.match_key_digest, \
             s.arrived_at, s.dedup_digest",
        leaves.signals_leaf
    );
    let rows = query_unnamed_in(
        tx,
        log,
        CONSUME_SIGNAL,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int8,
            ParameterType::Int2,
            ParameterType::Int4,
        ],
        &[
            &write.run.workflow_run_id,
            &signal_seq,
            &write.run.retention_class_id,
            &write.step_seq,
        ],
        deadline,
    )
    .await?;
    let row = first_row(rows).ok_or_else(|| {
        ContractBreach::impossible(
            format!(
                "signal {signal_seq} of workflow run {}",
                write.run.workflow_run_id
            ),
            "it was consumed before its wait took it",
        )
    })?;
    let name_id: i32 = row_value(&row, CONSUME_SIGNAL, "signal_name_id")?;
    let signal = taken_signal_of(&row, signal_seq)?;
    let mut data = Vec::with_capacity(28);
    data.extend_from_slice(&name_id.to_be_bytes());
    data.extend_from_slice(signal.dedup_digest.as_bytes());
    data.extend_from_slice(&signal_seq.to_be_bytes());
    let _event_seq = insert_durable_workflow_event_in(
        tx,
        log,
        &leaves.events_leaf,
        (write.run.workflow_run_id, write.run.retention_class_id),
        &DurableWorkflowEvent {
            at: resolved_signal_event_at(write.ended_at, signal.arrived_at),
            kind: WorkflowEventKind::SignalConsumed,
            code: None,
            step_seq: Some(write.step_seq),
            data: Some(&data),
            state_after: None,
        },
        deadline,
    )
    .await?;
    Ok(signal)
}

/// The stored values of the signal `signal_seq`, from the answer of [`CONSUME_SIGNAL`].
fn taken_signal_of(row: &Row, signal_seq: i64) -> Result<StoredSignal, RowDecodeError> {
    Ok(StoredSignal {
        signal_seq,
        name: row_value(row, CONSUME_SIGNAL, "name")?,
        payload: row_value(row, CONSUME_SIGNAL, "payload")?,
        match_key_text: row_value(row, CONSUME_SIGNAL, "match_key_text")?,
        match_key_digest: row_value(row, CONSUME_SIGNAL, "match_key_digest")?,
        arrived_at: row_value(row, CONSUME_SIGNAL, "arrived_at")?,
        dedup_digest: row_value(row, CONSUME_SIGNAL, "dedup_digest")?,
    })
}

const OPEN_SIGNAL_WAIT_STATEMENT: &str = "durable_open_signal_wait";

/// The open wait of a plan as the matching sees it.
///
/// Errors: [`RowDecodeError::Shape`] when a wait-for-all row lacks
/// `remaining_members` or holds a negative count.
pub(super) fn open_signal_wait(
    stored: &StoredMembers,
    step_seq: i32,
    due_at: Option<DateTime<Utc>>,
    remaining: Option<i32>,
) -> Result<OpenSignalWait, RowDecodeError> {
    let mut wait = OpenSignalWait {
        step_seq,
        kind: open_wait_kind(
            OPEN_SIGNAL_WAIT_STATEMENT,
            step_kind_code(stored.kind),
            remaining,
        )?,
        due_at,
        signal_members: Vec::new(),
        work_members: Vec::new(),
        change_targets: Vec::new(),
    };
    for member in &stored.members {
        match member {
            StoredMember::Step { step_seq } => wait.work_members.push(*step_seq),
            StoredMember::Signal {
                name_id,
                match_key_digest,
                ..
            } => wait.signal_members.push(SignalMember {
                name_id: *name_id,
                match_key_digest: *match_key_digest,
            }),
            StoredMember::Observe { watched, .. } => {
                wait.change_targets.push(watched.target_id());
            }
            StoredMember::Reply(sent) => wait.change_targets.push(sent.receiver.workflow_run_id),
            StoredMember::AbsentChange { target_id, .. } => wait.change_targets.push(*target_id),
        }
    }
    Ok(wait)
}

/// The read of one other-run member: its codec-free answer, or the token it waits with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChangeMemberRead {
    Answered(StoredChangeAnswer),
    Waiting(SeenToken),
}

/// What a reply fact is for the member that waits for the reply. `Value` is as in
/// [`ReplyFact`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplyMemberRead<Value> {
    /// The receiver replied: the value of its reply step answers the member.
    Replied {
        reply_step_seq: i32,
        stored_value: Value,
        codec_root: Uuid,
    },
    /// The answer that no reply comes, or the token that the member waits with.
    NoReply(ChangeMemberRead),
}

/// Holds the task runs that `members` watch, before their facts are read one by one
/// ([`hold_watched_task_runs_in`]). The caller holds the lock S of every watched
/// workflow run.
pub(super) async fn hold_task_runs_of_members_in<'member>(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    members: impl Iterator<Item = &'member StoredMember>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let watched = members.filter_map(|member| match member {
        StoredMember::Observe { watched, .. } => Some(*watched),
        StoredMember::Step { .. }
        | StoredMember::Signal { .. }
        | StoredMember::Reply(_)
        | StoredMember::AbsentChange { .. } => None,
    });
    hold_watched_task_runs_in(tx, log, watched, deadline).await
}

/// Reads one other-run member's fact (the caller holds the target's lock S, and called
/// [`hold_task_runs_of_members_in`] for the members that it reads).
pub(super) async fn read_change_member_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    member: &StoredMember,
    deadline: WorkDeadline,
) -> Result<Option<ChangeMemberRead>, BrokerError> {
    match member {
        StoredMember::Observe { watched, after } => {
            let read = read_change_fact_in_tx(tx, log, *watched, *after, deadline).await?;
            Ok(Some(match read {
                MemberFactRead::Changed(fact) => {
                    ChangeMemberRead::Answered(StoredChangeAnswer::Observed(fact))
                }
                MemberFactRead::Refused(refusal) => {
                    ChangeMemberRead::Answered(StoredChangeAnswer::Refused(refusal))
                }
                MemberFactRead::Unchanged(token) => ChangeMemberRead::Waiting(token),
            }))
        }
        StoredMember::Reply(sent) => Ok(Some(read_reply_member(tx, log, *sent, deadline).await?)),
        StoredMember::AbsentChange { reason, .. } => Ok(Some(ChangeMemberRead::Answered(
            StoredChangeAnswer::Refused(reason.clone()),
        ))),
        StoredMember::Step { .. } | StoredMember::Signal { .. } => Ok(None),
    }
}

async fn read_reply_member(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    sent: SentSignalRef,
    deadline: WorkDeadline,
) -> Result<ChangeMemberRead, BrokerError> {
    let fact = read_reply_fact_in_tx(tx, log, sent, deadline).await?;
    Ok(match ReplyMemberRead::of(fact) {
        ReplyMemberRead::Replied {
            stored_value,
            codec_root,
            ..
        } => ChangeMemberRead::Answered(StoredChangeAnswer::Replied {
            stored_value,
            codec_root,
        }),
        ReplyMemberRead::NoReply(read) => read,
    })
}

impl<Value> ReplyMemberRead<Value> {
    /// What `fact` is for the member that waits for the reply. Pure.
    pub fn of(fact: ReplyFact<Value>) -> Self {
        use perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason;
        let no_reply = match fact {
            ReplyFact::Replied {
                reply_step_seq,
                stored_value,
                receiver_root,
            } => {
                return Self::Replied {
                    reply_step_seq,
                    stored_value,
                    codec_root: receiver_root,
                }
            }
            ReplyFact::NotYet { .. } => ChangeMemberRead::Waiting(SeenToken::NotSeenYet),
            ReplyFact::NotComing {
                cause,
                receiver_end,
            } => ChangeMemberRead::Answered(StoredChangeAnswer::ReplyNotComing {
                cause,
                receiver_end,
            }),
            ReplyFact::SignalNotFound => {
                ChangeMemberRead::Answered(StoredChangeAnswer::ReplySignalNotFound)
            }
            ReplyFact::ReceiverAbsent(reason) => {
                ChangeMemberRead::Answered(StoredChangeAnswer::Refused(match reason {
                    WorkflowAbsenceReason::RunDroppedByRetention => {
                        ChangeMemberRefusal::RunDroppedByRetention
                    }
                    WorkflowAbsenceReason::RunDroppedOutsideRetention => {
                        ChangeMemberRefusal::RunDroppedOutsideRetention
                    }
                    WorkflowAbsenceReason::RunNotFound => ChangeMemberRefusal::RunNotFound,
                    WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
                        ChangeMemberRefusal::RunNotFoundMayStillCommit
                    }
                }))
            }
        };
        Self::NoReply(no_reply)
    }
}

fn row_value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    name: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement,
        column: name,
        cause,
    })
}

#[cfg(test)]
pub(super) mod tests {
    use std::time::Duration;

    use chrono::{DateTime, Utc};
    use uuid::Uuid;

    use super::*;
    use crate::durable::journal_state::StoredRecordedWaitAnswer as RecordedWaitAnswer;
    use crate::durable::tests::DurableFixture;
    use crate::durable::waits::StoredWaitKind;
    use perennial_core_db::db::IsolationLevel;
    use perennial_core_db::db_test_support::errors::test_deadline;
    use perennial_core_model::catalog::QuarantineReason;
    use perennial_core_model::core::value_codec::STORED_WRAPPER_MAXIMUM;
    use perennial_core_store::broker::claims::{load_retention_classes_on, retention_leaf_name};
    use perennial_core_store::broker::core_rows::{checkout_batch, query_unnamed_in};
    use perennial_core_store::history::identity::uuid7::mint_workflow_id;
    use perennial_core_store::workflow_engine::change_waiters::TaskEndOutcome;
    use perennial_core_store::workflow_engine::quarantine::render_quarantine_detail;
    use perennial_core_store::workflow_engine::signals::{
        prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendAnswer,
        SignalSendRequest, SignalSender,
    };
    use perennial_core_store::workflow_engine::stored_run::StoredObservedFact;

    static TEST_CHECKOUT: TypedStatement =
        TypedStatement::new("history_signal_order_test_checkout", "SELECT 1", &[]);

    /// The leaf tables of the run `run`, whose class has the facts `meta`.
    pub(in crate::durable::waits) fn leaves_of(
        run: Uuid,
        class_id: i16,
        meta: perennial_core_db::db::retention_class_cache::RetentionClassMeta,
    ) -> LeafNames {
        let name = |table: &str| {
            retention_leaf_name(table, run, class_id, meta).expect("the leaf of the run")
        };
        LeafNames {
            task_ends_leaf: name("perennial_task_run_ends"),
            run_leaf: name("perennial_workflow_runs"),
            steps_leaf: name("perennial_workflow_run_steps"),
            outcomes_leaf: name("perennial_workflow_run_step_outcomes"),
            published_leaf: name("perennial_workflow_run_published_values"),
            events_leaf: name("perennial_workflow_run_events"),
            wake_ups_leaf: name("perennial_workflow_run_wake_ups"),
            signals_leaf: name("perennial_workflow_run_signals"),
            replies_leaf: name("perennial_workflow_run_signal_replies"),
        }
    }

    async fn send_approval_signal(fx: &DurableFixture, run: Uuid) -> i64 {
        let prepared = prepare_signal(
            SignalSendRequest {
                target: WorkflowRunLocation {
                    workflow_run_id: run,
                    retention_class_id: fx.wf_rc_id,
                },
                expected:
                    perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                        "dur.parent".to_owned(),
                    ),
                signal_name: "approval".to_owned(),
                payload: b"1".to_vec(),
                match_key: SignalMatchKey::NoKey,
                dedup: SignalDedup::ByRequestId,
                request_id: mint_workflow_id().expect("a request id"),
            },
            SignalSender::Caller,
        )
        .expect("a valid signal");
        let sent = send_signal(&fx.pool, StatementLog::Off, None, None, &prepared)
            .await
            .expect("the signal is accepted");
        let SignalSendAnswer::Accepted { signal_seq, .. } = sent else {
            panic!("expected an accepted signal, got {sent:?}");
        };
        signal_seq
    }

    async fn arrived_at_of(
        fx: &DurableFixture,
        leaves: &LeafNames,
        run: Uuid,
        signal_seq: i64,
    ) -> DateTime<Utc> {
        fx.db
            .client()
            .query_one(
                &format!(
                    "SELECT arrived_at FROM perennial.{} \
                     WHERE workflow_run_id = $1 AND signal_seq = $2 AND retention_class_id = $3",
                    leaves.signals_leaf
                ),
                &[&run, &signal_seq, &fx.wf_rc_id],
            )
            .await
            .expect("the signal row")
            .get(0)
    }

    async fn consumed_event_at_of(
        fx: &DurableFixture,
        leaves: &LeafNames,
        run: Uuid,
    ) -> DateTime<Utc> {
        fx.db
            .client()
            .query_one(
                &format!(
                    "SELECT at FROM perennial.{} WHERE workflow_run_id = $1 AND kind = 11",
                    leaves.events_leaf
                ),
                &[&run],
            )
            .await
            .expect("the consumed event")
            .get(0)
    }

    /// A wait-answer transaction whose `now()` is before the signal's
    /// `arrived_at` (controlled by sleeping before the signal send) records its
    /// consumed event after the accepted signal in history order.
    #[tokio::test]
    async fn a_consumed_signal_event_sorts_after_its_accepted_signal_when_the_wait_transaction_started_first(
    ) {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let deadline = test_deadline();
        let mut conn = checkout_batch(&fx.pool, &TEST_CHECKOUT, deadline)
            .await
            .expect("a pool connection");
        let classes =
            load_retention_classes_on(&mut conn, StatementLog::Off, &[fx.wf_rc_id], deadline)
                .await
                .expect("the retention classes");
        let leaves = leaves_of(run, fx.wf_rc_id, classes[&fx.wf_rc_id]);
        let mut tx = conn
            .begin(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("the early wait transaction");
        let rows = query_unnamed_in(
            &mut tx,
            StatementLog::Off,
            "history_signal_order_test_now",
            "SELECT perennial.perennial_now() AS tx_now",
            &[],
            &[],
            deadline,
        )
        .await
        .expect("the wait transaction time");
        let tx_now: DateTime<Utc> = rows[0].try_get("tx_now").expect("tx_now");
        tokio::time::sleep(Duration::from_millis(20)).await;
        let signal_seq = send_approval_signal(&fx, run).await;
        let arrived_at = arrived_at_of(&fx, &leaves, run, signal_seq).await;
        assert!(
            tx_now < arrived_at,
            "the wait transaction time {tx_now} is not before the signal arrival {arrived_at}"
        );
        let answer = WaitOutcomeValue::TakenSignal { signal_seq };
        let write = WaitAnswerWrite {
            run: WorkflowRunLocation {
                workflow_run_id: run,
                retention_class_id: fx.wf_rc_id,
            },
            wake_up_generation: 1,
            kind: StoredWaitKind::First,
            step_seq: 1,
            ended_at: tx_now,
            ended_rank: 1,
            answer: &answer,
            all_members_answered: false,
        };
        consume_signal(
            &mut tx,
            StatementLog::Off,
            &leaves,
            &write,
            signal_seq,
            deadline,
        )
        .await
        .expect("the wait consumes the signal");
        tx.commit(deadline)
            .await
            .expect("the wait transaction commits");
        let event_at = consumed_event_at_of(&fx, &leaves, run).await;
        assert!(
            event_at > arrived_at,
            "the consumed event at {event_at} must sort after its accepted signal at {arrived_at} \
             (the wait transaction time was {tx_now})"
        );
    }

    /// The values of two ended runs together are over the bound of one record:
    /// the answer is the cause of a quarantine that names its step.
    #[test]
    fn an_answer_over_the_bound_of_its_record_is_the_cause_of_a_quarantine() {
        let ended = |member: usize| {
            let answer = StoredChangeAnswer::Observed(StoredObservedFact::TaskEnded {
                outcome: TaskEndOutcome::Completed,
                ended_at: DateTime::<Utc>::from_timestamp_micros(1_000_000).expect("a time"),
                cancel_cause: None,
                deadline_cause: None,
                failure: None,
                stored_result: Some(vec![0; STORED_WRAPPER_MAXIMUM / 2]),
                codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
                    uuid::Uuid::nil(),
                ),
            });
            (member, answer)
        };
        let over = WaitAnswerDraft::Recorded(RecordedWaitAnswer::AllEnded {
            changes: vec![ended(0), ended(1)],
        });
        let detail = WaitOutcomeValue::of(&over, 3).expect_err("the answer is over the bound");
        assert_eq!(detail.reason(), QuarantineReason::RecordUnreadable);
        let text = render_quarantine_detail(&detail);
        assert!(text.contains("wait step 3"), "{text}");
    }

    #[test]
    fn the_resolved_signal_event_time_is_strictly_after_its_arrival_when_the_transaction_is_not() {
        let arrived = DateTime::<Utc>::from_timestamp_micros(1_000_000).expect("a time");
        let one = chrono::TimeDelta::microseconds(1);
        assert_eq!(
            resolved_signal_event_at(arrived - one, arrived),
            arrived + one
        );
        assert_eq!(resolved_signal_event_at(arrived, arrived), arrived + one);
        assert_eq!(
            resolved_signal_event_at(arrived + one, arrived),
            arrived + one
        );
        assert_eq!(
            resolved_signal_event_at(arrived + chrono::TimeDelta::microseconds(5), arrived),
            arrived + chrono::TimeDelta::microseconds(5)
        );
    }

    #[test]
    fn open_signal_wait_refuses_a_wait_for_all_with_no_count_or_a_negative_count() {
        let stored = StoredMembers {
            kind: StoredWaitKind::All,
            members: Vec::new(),
            main_members: 0,
        };
        let ok = open_signal_wait(&stored, 7, None, Some(2)).expect("valid wait-for-all");
        assert_eq!(
            ok.kind,
            perennial_core_store::workflow_engine::signals::matching::OpenWaitKind::WaitAll {
                remaining_members: 2
            }
        );
        for bad in [None, Some(-1)] {
            assert!(
                matches!(
                    open_signal_wait(&stored, 7, None, bad),
                    Err(RowDecodeError::Shape { .. })
                ),
                "{bad:?}"
            );
        }
    }
}
