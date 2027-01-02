//! The engine path of a root workflow start: the steps that run in an engine
//! transaction, in the lock order of the module docs of
//! [`start_statement`](super).
//!
//! Each stage is one function. The rules that need no statement are in
//! [`resolve`](super::resolve); the statements that write the runs are built
//! in [`insert`](super::insert) and run here on the engine's own transaction.
//!
//! A start has two parts: [`lock_start_items_on_tx`] takes every lock that
//! comes before the key rows, and [`apply_locked_start_items_on_tx`] claims
//! the keys and writes the runs. A caller that locks a key row of its own
//! does it between the two.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::cluster_value_limit::{cluster_value_limit, ClusterValueLimit};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::insert::{execute_insert_in, owe_notices_statement, StartNotices};
use super::resolve::{
    closed_range_refusal, forever_classes, period_entries, range_assignments,
    refuse_unopened_classes, registered_limit_of, resolve_items, resolve_timings, stored_limit_of,
    ClassKinds, PeriodEntries, PreparedInsertRow, RangeAssignments, RegisteredVersionMeta,
    ResolvedWorkflowItem, VersionRow,
};
use super::{
    is_unique_violation, read_run_limit_max_open, start_outcome_of_answer_facts, AppliedStartBatch,
    StartAnswerFacts, StartLimitDisposition, StartLineage, StartMode, StartWorkflowBatchAnswer,
    StartWorkflowError, StartWorkflowItemOutcome, ACQUIRE_LIMIT_KEY_LOCKS,
    ACQUIRE_ROOT_START_ID_LOCKS, ADMIT_ID_RANGES, COMMIT_WAITS_FOR_REPLICATION,
    INSERT_IDEMPOTENCY_KEYS, LOAD_RETENTION_CLASSES, LOAD_WORKFLOW_VERSIONS, LOCK_CONFLICTING_KEYS,
    MOVE_EXPIRED_KEYS, READ_CLOCK_AND_SETTINGS, RESOLVE_PERIOD_RANGES, UPSERT_ROUTE_PRIORITIES,
};
use crate::broker::claims::load_classes_in;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, count_column, execute_in, one_row, query_in, StatementLog};
use crate::broker::enqueue_task::{each_met_key_locked, ReplayedRunEnd};
use crate::broker::error::BrokerError;
use crate::broker::run_limits::{
    arrive_due_entries_of_keys, arrive_new_runs, move_promoted_entries_in, ArrivedWaiting, NewRun,
    NewRunArrival, NewRunArrivals, NewRunKind,
};
use crate::history::identity::call_clock::CallClock;
use crate::history::partitions::forever::unopened_forever_classes_in;
use crate::history::rerun::caller::RunsToArrive;
use crate::history::rerun::{CallerRowRefused, CallerTransaction, OwnTransactionError};
use crate::workflow_engine::limit_keying::RegisteredLimitColumns;
use crate::workflow_engine::start::{PreparedWorkflowStart, WorkflowStartValidationError};
use crate::workflow_engine::started_entries::first_wake_up_due;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::{
    StoredDeadlineError, WorkflowForm, WorkflowRunDeadline,
};
use perennial_core_model::core::defaults::{LOCK_NS_LIMIT_KEY, LOCK_NS_ROOT_START_ID};

/// The stored facts of a workflow run whose key names its own request id: the
/// answer first given for that request.
static REPLAYED_OWN_START_OUTCOME: TypedStatement = TypedStatement::new(
    "durable_replayed_own_start_outcome",
    "SELECT w.workflow_version_id, wv.version, w.form, w.deadline, \
            w.answer_due_at, w.answer_route_id, w.run_limit_id, \
            w.answer_limit_kind, w.answer_limit_wait_seq, w.answer_limit_arrives_at \
     FROM perennial.perennial_workflow_runs w \
     JOIN perennial.perennial_workflow_versions wv ON wv.workflow_version_id = w.workflow_version_id \
     WHERE w.id = $1 AND w.retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

/// Applies root starts inside an open engine transaction; `lineage` names who
/// started them. The caller owns the commit.
pub(super) async fn apply_in_engine_transaction(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &[PreparedWorkflowStart],
    lineage: StartLineage,
    mode: StartMode,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    let locked = lock_start_items_on_tx(tx, log, items, mode, deadline).await?;
    apply_locked_start_items_on_tx(tx, log, locked, lineage, deadline).await
}

/// Root starts whose locks the transaction holds, with what their lock part
/// read: the database clock, and each item resolved against its version.
pub struct LockedStarts<'items> {
    items: &'items [PreparedWorkflowStart],
    db_now: DateTime<Utc>,
    resolved: Vec<ResolvedWorkflowItem>,
}

/// The lock part of root starts: reads their registered facts, then takes the
/// root start id locks, the id range locks and the limit key locks, and
/// writes the route priority rows. It locks no key row and writes no run.
///
/// Errors: the refusal that the clock, the sizes, the id ranges or the
/// registered versions give, or a failed statement. The caller rolls back.
#[compiled_once]
pub async fn lock_start_items_on_tx<'items>(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    items: &'items [PreparedWorkflowStart],
    mode: StartMode,
    deadline: WorkDeadline,
) -> Result<LockedStarts<'items>, StartWorkflowError> {
    let run = EngineRun { log, deadline };
    check_keys_not_repeated(items)?;
    let (db_now, registered_limit) = run.read_clock(tx).await?;
    let limit = stored_limit_of(registered_limit)?;
    let timings = resolve_timings(items, db_now, limit, mode)?;
    let ranges = run.load_ranges(tx, items).await?;
    let versions = run.load_versions(tx, items).await?;
    let resolved = resolve_items(items, &versions, timings)?;
    run.lock_root_ids(tx, items).await?;
    run.admit_ranges(tx, items, &ranges).await?;
    run.lock_limit_keys(tx, &resolved).await?;
    run.upsert_route_priorities(tx, &resolved).await?;
    Ok(LockedStarts {
        items,
        db_now: db_now.transaction_start,
        resolved,
    })
}

/// The write part of root starts whose locks are held: claims their key rows
/// and writes the runs with their wake-up entries; `lineage` names who
/// started them. The caller owns the commit.
///
/// Errors: the refusal of a key or of a full run limit, or a failed
/// statement. Rows of the starts can be written then: the caller rolls back.
#[compiled_once]
pub async fn apply_locked_start_items_on_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    locked: LockedStarts<'_>,
    lineage: StartLineage,
    deadline: WorkDeadline,
) -> Result<AppliedStartBatch, StartWorkflowError> {
    let run = EngineRun { log, deadline };
    let LockedStarts {
        items,
        db_now,
        resolved,
    } = locked;
    let mut replayed = run.claim_keys(tx, items).await?;
    if replayed.len() == items.len() {
        return run.replay_only(tx, items.len(), replayed).await;
    }
    let state7_drained = run.drain_due_entries(tx, &resolved, &replayed).await?;
    let plan = run
        .plan_rows(tx, items, &resolved, &replayed, db_now)
        .await?;
    let notice_routes = run.write_rows(tx, items, &resolved, &plan, lineage).await?;
    let to_arrive = plan.runs_to_arrive();
    let mut started = plan.started;
    let ordered = (0..items.len())
        .filter_map(|index| replayed.remove(&index).or_else(|| started.remove(&index)))
        .collect();
    Ok(AppliedStartBatch {
        answer: StartWorkflowBatchAnswer { items: ordered },
        notice_routes,
        state7_drained,
        to_arrive,
    })
}

/// The refusal of a key that two items of the batch share.
fn check_keys_not_repeated(items: &[PreparedWorkflowStart]) -> Result<(), StartWorkflowError> {
    let mut seen: HashMap<Uuid, usize> = HashMap::new();
    for (second_index, item) in items.iter().enumerate() {
        let Some(once) = &item.once else { continue };
        if let Some(&first_index) = seen.get(&once.key_digest) {
            return Err(WorkflowStartValidationError::KeyRepeatedInBatch {
                first_index,
                second_index,
                key_digest: once.key_digest,
            }
            .into());
        }
        seen.insert(once.key_digest, second_index);
    }
    Ok(())
}

/// What the stages share: the statement log and the deadline of the unit.
struct EngineRun {
    log: StatementLog,
    deadline: WorkDeadline,
}

/// The rows to write, the answers of the started items, and the routes that
/// owe a wake-up notice.
struct RowPlan {
    rows: Vec<PreparedInsertRow>,
    routes_with_state1: BTreeSet<i32>,
    started: HashMap<usize, StartWorkflowItemOutcome>,
}

impl RowPlan {
    /// Whether a row of the plan is a run that a worker arrives at its run
    /// limit when it is due. Pure.
    fn runs_to_arrive(&self) -> RunsToArrive {
        RunsToArrive::among(self.rows.iter().filter(|row| row.state == 7))
    }
}

/// The wrapper of a failed statement as the error of the start.
fn broker<E: Into<BrokerError>>(failure: E) -> StartWorkflowError {
    StartWorkflowError::Broker(failure.into())
}

impl EngineRun {
    /// The database clock and the registered stored value limit.
    async fn read_clock(
        &self,
        tx: &mut Transaction<'_>,
    ) -> Result<(CallClock, ClusterValueLimit), StartWorkflowError> {
        let statement = &READ_CLOCK_AND_SETTINGS;
        let rows = query_in(tx, self.log, &statement.bind().finish(), self.deadline)
            .await
            .map_err(broker)?;
        let row = one_row(rows, statement).map_err(broker)?;
        let db_now = CallClock {
            transaction_start: column(&row, statement, "db_now").map_err(broker)?,
            called_at: column(&row, statement, "called_at").map_err(broker)?,
        };
        let limit = cluster_value_limit(&row, statement).map_err(broker)?;
        Ok((db_now, limit))
    }

    /// The workflow-family classes of the items, and the period range of each
    /// item that needs one. An item of a forever class needs the partitions of
    /// its class.
    async fn load_ranges(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
    ) -> Result<RangeAssignments, StartWorkflowError> {
        let classes: Vec<i16> = items
            .iter()
            .map(|item| item.retention_class_id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let loaded = load_classes_in(tx, self.log, &classes, self.deadline)
            .await
            .map_err(broker)?;
        let class_kinds: ClassKinds = loaded
            .iter()
            .map(|(&id, class)| (id, (class.family.as_i16(), class.meta.kind_code())))
            .collect();
        let entries = period_entries(items, &class_kinds)?;
        let forever = forever_classes(&class_kinds);
        let family = perennial_core_model::core::declarations::RetentionFamily::Workflow;
        let unopened = unopened_forever_classes_in(tx, self.log, family, &forever, self.deadline)
            .await
            .map_err(broker)?;
        refuse_unopened_classes(items, &unopened)?;
        match entries.indexes.is_empty() {
            true => range_assignments(items, &[]),
            false => self.resolve_ranges(tx, items, &entries).await,
        }
    }

    async fn resolve_ranges(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
        entries: &PeriodEntries,
    ) -> Result<RangeAssignments, StartWorkflowError> {
        let statement = &RESOLVE_PERIOD_RANGES;
        let rows = query_in(
            tx,
            self.log,
            &statement
                .bind()
                .value(&entries.indexes)
                .value(&entries.classes)
                .value(&entries.ids)
                .finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        let mut pairs = Vec::with_capacity(rows.len());
        for row in &rows {
            let index: i32 = column(row, statement, "item_index").map_err(broker)?;
            let range: Option<i32> = column(row, statement, "range_id").map_err(broker)?;
            let index: usize =
                count_column(statement.name(), "item_index", index).map_err(broker)?;
            pairs.push((index, range));
        }
        range_assignments(items, &pairs)
    }

    /// The registered versions of the workflows that the items name.
    async fn load_versions(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
    ) -> Result<Vec<VersionRow>, StartWorkflowError> {
        let names: Vec<String> = items
            .iter()
            .map(|item| item.workflow_name.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let statement = &LOAD_WORKFLOW_VERSIONS;
        let rows = query_in(
            tx,
            self.log,
            &statement.bind().value(&names).finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        rows.iter().map(version_row).collect()
    }

    /// Advisory lock 1: the root start id lock, in ascending hash order.
    async fn lock_root_ids(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
    ) -> Result<(), StartWorkflowError> {
        let root_ids: Vec<Uuid> = items.iter().map(|item| item.workflow_run_id).collect();
        let namespace = LOCK_NS_ROOT_START_ID;
        let _locked = query_in(
            tx,
            self.log,
            &ACQUIRE_ROOT_START_ID_LOCKS
                .bind()
                .value(&namespace)
                .value(&root_ids)
                .finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        Ok(())
    }

    /// Advisory lock 2: the shared lock of each id range, through the range
    /// admission.
    async fn admit_ranges(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
        ranges: &RangeAssignments,
    ) -> Result<(), StartWorkflowError> {
        if ranges.sorted.is_empty() {
            return Ok(());
        }
        let statement = &ADMIT_ID_RANGES;
        let rows = query_in(
            tx,
            self.log,
            &statement.bind().value(&ranges.sorted).finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        let row = one_row(rows, statement).map_err(broker)?;
        let not_open: Vec<i32> = column(&row, statement, "not_open").map_err(broker)?;
        closed_range_refusal(items, ranges, &not_open)
    }

    /// Advisory lock 3: the limit key lock of each non-delayed limited item,
    /// in ascending lock-key order.
    async fn lock_limit_keys(
        &self,
        tx: &mut Transaction<'_>,
        resolved: &[ResolvedWorkflowItem],
    ) -> Result<(), StartWorkflowError> {
        let (ids, keys): (Vec<i32>, Vec<Uuid>) = resolved
            .iter()
            .filter(|item| !item.is_delayed)
            .filter_map(|item| item.run_limit_id.zip(item.limit_key_digest))
            .unzip();
        if ids.is_empty() {
            return Ok(());
        }
        let namespace = LOCK_NS_LIMIT_KEY;
        let _locked = query_in(
            tx,
            self.log,
            &ACQUIRE_LIMIT_KEY_LOCKS
                .bind()
                .value(&namespace)
                .value(&ids)
                .value(&keys)
                .finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        Ok(())
    }

    /// Writes the route priority pairs, ascending, before any key row is locked.
    async fn upsert_route_priorities(
        &self,
        tx: &mut Transaction<'_>,
        resolved: &[ResolvedWorkflowItem],
    ) -> Result<(), StartWorkflowError> {
        let pairs: BTreeSet<(i32, i16)> = resolved
            .iter()
            .map(|item| (item.route_id, item.priority))
            .collect();
        let routes: Vec<i32> = pairs.iter().map(|(route, _)| *route).collect();
        let priorities: Vec<i16> = pairs.iter().map(|(_, priority)| *priority).collect();
        let _written = execute_in(
            tx,
            self.log,
            &UPSERT_ROUTE_PRIORITIES
                .bind()
                .value(&routes)
                .value(&priorities)
                .finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        Ok(())
    }
}

/// The registered version of one row of the version statement.
fn version_row(row: &tokio_postgres::Row) -> Result<VersionRow, StartWorkflowError> {
    let statement = &LOAD_WORKFLOW_VERSIONS;
    let workflow_name: String = column(row, statement, "workflow_name").map_err(broker)?;
    let form_code: i16 = column(row, statement, "form").map_err(broker)?;
    let form = form_of(form_code)?;
    let workflow_version_id: i32 = column(row, statement, "workflow_version_id").map_err(broker)?;
    let run_deadline_kind: i16 = column(row, statement, "run_deadline_kind").map_err(broker)?;
    let run_deadline_micros: Option<i64> =
        column(row, statement, "run_deadline_micros").map_err(broker)?;
    let run_deadline = WorkflowRunDeadline::from_stored(run_deadline_kind, run_deadline_micros)
        .map_err(|cause| broker(broken_run_deadline(workflow_version_id, cause)))?;
    let run_limit_name: Option<String> =
        column(row, statement, "run_limit_name").map_err(broker)?;
    let run_limit_key_field: Option<String> =
        column(row, statement, "run_limit_key_field").map_err(broker)?;
    let run_limit = registered_limit_of(
        workflow_version_id,
        RegisteredLimitColumns {
            run_limit_id: column(row, statement, "run_limit_id").map_err(broker)?,
            scope: column(row, statement, "run_limit_scope").map_err(broker)?,
            name: run_limit_name.as_deref(),
            key_field: run_limit_key_field.as_deref(),
        },
    )?;
    Ok(VersionRow {
        workflow_name,
        meta: RegisteredVersionMeta {
            workflow_version_id,
            version: column(row, statement, "version").map_err(broker)?,
            form,
            wake_up_priority: column(row, statement, "wake_up_priority").map_err(broker)?,
            run_limit,
            route_id: column(row, statement, "route_id").map_err(broker)?,
            run_deadline,
        },
    })
}

/// The breach of a workflow version whose stored run deadline does not decode,
/// for `cause`. Pure.
pub fn broken_run_deadline(workflow_version_id: i32, cause: StoredDeadlineError) -> ContractBreach {
    let deadline = format!("the run deadline of workflow version {workflow_version_id}");
    ContractBreach::does_not_decode(deadline, cause)
}

/// The workflow form of its stored code.
pub(super) fn form_of(code: i16) -> Result<WorkflowForm, StartWorkflowError> {
    match code {
        1 => Ok(WorkflowForm::Graph),
        2 => Ok(WorkflowForm::DurableFunction),
        other => Err(broker(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: LOAD_WORKFLOW_VERSIONS.name(),
            reason: format!("unknown workflow form code {other}"),
        }))),
    }
}

/// The replays that the key claim found: item index to the run of its key.
type Replays = HashMap<usize, StartWorkflowItemOutcome>;

/// What the lock on a conflicting key row says about it.
struct KeyRow {
    digest: Uuid,
    subject: Uuid,
    request: Uuid,
    state: i16,
    end_kind: Option<i16>,
    expires_at: Option<DateTime<Utc>>,
    still_active: bool,
}

impl EngineRun {
    /// Claims or resolves the key rows of the keyed items, in ascending
    /// digest order: the replays of the items whose key names their own
    /// request, and the refusal of a key that names another.
    #[compiled_once]
    async fn claim_keys(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
    ) -> Result<Replays, StartWorkflowError> {
        let keyed: BTreeMap<Uuid, usize> = items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| item.once.as_ref().map(|once| (once.key_digest, index)))
            .collect();
        if keyed.is_empty() {
            return Ok(HashMap::new());
        }
        let inserted = self.insert_keys(tx, items, &keyed).await?;
        let conflicting: Vec<Uuid> = keyed
            .keys()
            .copied()
            .filter(|digest| !inserted.contains(digest))
            .collect();
        match conflicting.is_empty() {
            true => Ok(HashMap::new()),
            false => self.judge_conflicts(tx, items, &keyed, &conflicting).await,
        }
    }

    async fn insert_keys(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
        keyed: &BTreeMap<Uuid, usize>,
    ) -> Result<BTreeSet<Uuid>, StartWorkflowError> {
        let mut digests = Vec::with_capacity(keyed.len());
        let mut subjects = Vec::with_capacity(keyed.len());
        let mut requests = Vec::with_capacity(keyed.len());
        let mut keeps: Vec<Option<i64>> = Vec::with_capacity(keyed.len());
        for (&digest, &index) in keyed {
            let item = &items[index];
            if let Some(once) = &item.once {
                digests.push(digest);
                subjects.push(item.workflow_run_id);
                requests.push(item.request_digest);
                keeps.push(once.keep_micros);
            }
        }
        let statement = &INSERT_IDEMPOTENCY_KEYS;
        let rows = query_in(
            tx,
            self.log,
            &statement
                .bind()
                .value(&digests)
                .value(&subjects)
                .value(&requests)
                .value(&keeps)
                .finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        let mut inserted = BTreeSet::new();
        for row in &rows {
            inserted.insert(column::<Uuid>(row, statement, "key_digest").map_err(broker)?);
        }
        Ok(inserted)
    }

    async fn judge_conflicts(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
        keyed: &BTreeMap<Uuid, usize>,
        conflicting: &[Uuid],
    ) -> Result<Replays, StartWorkflowError> {
        let statement = &LOCK_CONFLICTING_KEYS;
        let rows = query_in(
            tx,
            self.log,
            &statement.bind().value(&conflicting.to_vec()).finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        each_met_key_locked(statement.name(), conflicting.len(), rows.len()).map_err(broker)?;
        let mut replays = HashMap::new();
        let mut moves = KeyMoves::default();
        for row in &rows {
            let key = key_row(row)?;
            let Some(&index) = keyed.get(&key.digest) else {
                continue;
            };
            match judge_key(index, &items[index], &key)? {
                KeyVerdict::Replay(outcome) => {
                    let outcome = match outcome {
                        StartWorkflowItemOutcome::Replayed {
                            workflow_run_id, ..
                        } if workflow_run_id == items[index].workflow_run_id => {
                            self.started_own_replay(tx, &items[index]).await?
                        }
                        other @ (StartWorkflowItemOutcome::Started { .. }
                        | StartWorkflowItemOutcome::Replayed { .. }) => other,
                    };
                    replays.insert(index, outcome);
                }
                KeyVerdict::Move => moves.push(&items[index], key.digest),
            }
        }
        self.move_expired(tx, &moves).await?;
        Ok(replays)
    }

    /// The first answer of a start whose key names its own pre-assigned run:
    /// the existing run's stored start facts, as `Started`.
    async fn started_own_replay(
        &self,
        tx: &mut Transaction<'_>,
        item: &PreparedWorkflowStart,
    ) -> Result<StartWorkflowItemOutcome, StartWorkflowError> {
        let bound = REPLAYED_OWN_START_OUTCOME
            .bind()
            .value(&item.workflow_run_id)
            .value(&item.retention_class_id)
            .finish();
        let rows = query_in(tx, self.log, &bound, self.deadline)
            .await
            .map_err(broker)?;
        let Some(row) = rows.first() else {
            return Err(ContractBreach::row_missing(
                format!(
                    "workflow run {}, which its key names,",
                    item.workflow_run_id
                ),
                "perennial_workflow_runs",
            )
            .into());
        };
        let stmt = &REPLAYED_OWN_START_OUTCOME;
        let workflow_version_id: i32 = column(row, stmt, "workflow_version_id").map_err(broker)?;
        let version: i16 = column(row, stmt, "version").map_err(broker)?;
        let form_code: i16 = column(row, stmt, "form").map_err(broker)?;
        let form = form_of(form_code)?;
        let facts = StartAnswerFacts {
            answer_due_at: column(row, stmt, "answer_due_at").map_err(broker)?,
            answer_route_id: column(row, stmt, "answer_route_id").map_err(broker)?,
            deadline: column(row, stmt, "deadline").map_err(broker)?,
            run_limit_id: column(row, stmt, "run_limit_id").map_err(broker)?,
            answer_limit_kind: column(row, stmt, "answer_limit_kind").map_err(broker)?,
            answer_limit_wait_seq: column(row, stmt, "answer_limit_wait_seq").map_err(broker)?,
            answer_limit_arrives_at: column(row, stmt, "answer_limit_arrives_at")
                .map_err(broker)?,
        };
        start_outcome_of_answer_facts(
            item.workflow_run_id,
            workflow_version_id,
            version,
            form,
            facts,
        )
    }

    async fn move_expired(
        &self,
        tx: &mut Transaction<'_>,
        moves: &KeyMoves,
    ) -> Result<(), StartWorkflowError> {
        if moves.digests.is_empty() {
            return Ok(());
        }
        let _moved = execute_in(
            tx,
            self.log,
            &MOVE_EXPIRED_KEYS
                .bind()
                .value(&moves.digests)
                .value(&moves.subjects)
                .value(&moves.requests)
                .value(&moves.keeps)
                .finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        Ok(())
    }
}

/// The key rows of expired keys that a new run takes over.
#[derive(Default)]
struct KeyMoves {
    digests: Vec<Uuid>,
    subjects: Vec<Uuid>,
    requests: Vec<Uuid>,
    keeps: Vec<Option<i64>>,
}

impl KeyMoves {
    fn push(&mut self, item: &PreparedWorkflowStart, digest: Uuid) {
        self.digests.push(digest);
        self.subjects.push(item.workflow_run_id);
        self.requests.push(item.request_digest);
        self.keeps
            .push(item.once.as_ref().and_then(|once| once.keep_micros));
    }
}

fn key_row(row: &tokio_postgres::Row) -> Result<KeyRow, StartWorkflowError> {
    let statement = &LOCK_CONFLICTING_KEYS;
    Ok(KeyRow {
        digest: column(row, statement, "key_digest").map_err(broker)?,
        subject: column(row, statement, "subject_id").map_err(broker)?,
        request: column(row, statement, "request_digest").map_err(broker)?,
        state: column(row, statement, "state").map_err(broker)?,
        end_kind: column(row, statement, "end_kind").map_err(broker)?,
        expires_at: column(row, statement, "expires_at").map_err(broker)?,
        still_active: column(row, statement, "still_active").map_err(broker)?,
    })
}

/// What a key row that exists already means for the item that names it.
enum KeyVerdict {
    /// The key names the item's own request: the item answers the run of the key.
    Replay(StartWorkflowItemOutcome),
    /// The key expired: the item's run takes it over.
    Move,
}

/// The verdict of the key row `key` for the item `item` at `index`.
///
/// Rule: the pre-assigned run id is the identity of a call. Two calls with
/// the same pre-assigned run id are the same call by definition; when the
/// key names that run and the request digest matches, the item answers the
/// stored first answer `Started` (never `Replayed`). This holds in every state
/// of the key: a call whose reply was lost comes again, and its run can have
/// ended and its key expired in between.
fn judge_key(
    index: usize,
    item: &PreparedWorkflowStart,
    key: &KeyRow,
) -> Result<KeyVerdict, StartWorkflowError> {
    if !matches!(key.state, 1 | 2) {
        return Err(broker(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: LOCK_CONFLICTING_KEYS.name(),
            reason: format!("unknown idempotency key state {}", key.state),
        })));
    }
    let (end_kind, kept_until) = match key.state {
        2 => (key.end_kind, key.expires_at),
        _ => (None, None),
    };
    let same_request = key.request == item.request_digest;
    let same_call = same_request && key.subject == item.workflow_run_id;
    match (key.still_active || same_call, same_request) {
        (true, true) => Ok(KeyVerdict::Replay(StartWorkflowItemOutcome::Replayed {
            workflow_run_id: key.subject,
            end_kind: ReplayedRunEnd::decode_row(LOCK_CONFLICTING_KEYS.name(), end_kind)
                .map_err(broker)?,
            kept_until,
        })),
        (true, false) => Err(StartWorkflowError::KeyConflict {
            item_index: index,
            key_digest: key.digest,
            existing_workflow_run_id: key.subject,
            existing_end_kind: ReplayedRunEnd::decode_row(LOCK_CONFLICTING_KEYS.name(), end_kind)
                .map_err(broker)?,
            kept_until,
        }),
        (false, _) => Ok(KeyVerdict::Move),
    }
}

impl EngineRun {
    /// A batch of replays only: confirms synchronous replication, then
    /// answers the replays in item order.
    async fn replay_only(
        &self,
        tx: &mut Transaction<'_>,
        count: usize,
        mut replays: Replays,
    ) -> Result<AppliedStartBatch, StartWorkflowError> {
        let _waited = query_in(
            tx,
            self.log,
            &COMMIT_WAITS_FOR_REPLICATION.bind().finish(),
            self.deadline,
        )
        .await
        .map_err(broker)?;
        let ordered = (0..count)
            .filter_map(|index| replays.remove(&index))
            .collect();
        Ok(AppliedStartBatch {
            answer: StartWorkflowBatchAnswer { items: ordered },
            notice_routes: Vec::new(),
            state7_drained: 0,
            to_arrive: RunsToArrive::NoneWaits,
        })
    }

    /// Moves the due state-7 entries of each limit key that a non-delayed,
    /// non-replayed item touches into the limit, in due order. Gives how many.
    async fn drain_due_entries(
        &self,
        tx: &mut Transaction<'_>,
        resolved: &[ResolvedWorkflowItem],
        replays: &Replays,
    ) -> Result<usize, StartWorkflowError> {
        let keys: BTreeSet<(i32, Uuid)> = resolved
            .iter()
            .filter(|item| !replays.contains_key(&item.index) && !item.is_delayed)
            .filter_map(|item| item.run_limit_id.zip(item.limit_key_digest))
            .collect();
        let drained = arrive_due_entries_of_keys(tx, self.log, &keys, self.deadline).await?;
        Ok(drained)
    }

    /// Arrives the non-delayed, non-replayed items at their run limits, in item
    /// order.
    async fn arrive_items(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
        resolved: &[ResolvedWorkflowItem],
        replays: &Replays,
    ) -> Result<NewRunArrivals, StartWorkflowError> {
        let arriving: Vec<NewRun> = resolved
            .iter()
            .filter(|meta| !replays.contains_key(&meta.index) && !meta.is_delayed)
            .filter_map(|meta| {
                let (run_limit_id, limit_key_digest) =
                    meta.run_limit_id.zip(meta.limit_key_digest)?;
                let item = &items[meta.index];
                Some(NewRun {
                    run_id: item.workflow_run_id,
                    retention_class_id: item.retention_class_id,
                    run_limit_id,
                    limit_key_digest,
                })
            })
            .collect();
        let kind = NewRunKind::WorkflowRuns;
        let arrivals = arrive_new_runs(tx, self.log, kind, &arriving, self.deadline).await?;
        Ok(arrivals)
    }

    /// The row of each non-replayed item: arrival at its run limit when it is
    /// due now, state 7 when it is delayed, a free entry when it has no limit.
    async fn plan_rows(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
        resolved: &[ResolvedWorkflowItem],
        replays: &Replays,
        db_now: DateTime<Utc>,
    ) -> Result<RowPlan, StartWorkflowError> {
        let arrivals = self.arrive_items(tx, items, resolved, replays).await?;
        let mut rows = Vec::with_capacity(items.len().saturating_sub(replays.len()));
        let mut routes_with_state1 = BTreeSet::new();
        for meta in resolved
            .iter()
            .filter(|meta| !replays.contains_key(&meta.index))
        {
            let row = match (meta.run_limit_id, meta.limit_key_digest) {
                (None, None) => PreparedInsertRow::unlimited(meta),
                (Some(limit_id), Some(_)) if meta.is_delayed => {
                    PreparedInsertRow::arrives_when_due(meta, limit_id, db_now)
                }
                (Some(limit_id), Some(key)) => {
                    let run_id = items[meta.index].workflow_run_id;
                    match arrivals.of(run_id).map_err(broker)? {
                        NewRunArrival::Held { from } => held_row(meta, limit_id, from),
                        NewRunArrival::Waiting { wait_seq } => {
                            waiting_row(meta, limit_id, wait_seq, db_now)
                        }
                        NewRunArrival::Refused => {
                            return Err(self.limit_full(tx, meta, limit_id, key).await)
                        }
                    }
                }
                (None, Some(_)) | (Some(_), None) => {
                    return Err(StartWorkflowError::RunLimitOfDefinitionDiffers {
                        item_index: meta.index,
                        workflow_name: items[meta.index].workflow_name.clone(),
                        version: meta.version,
                    })
                }
            };
            if row.state == 1 {
                routes_with_state1.insert(meta.route_id);
            }
            rows.push(row);
        }
        let started = super::insert::started_of(resolved, &rows, items);
        Ok(RowPlan {
            rows,
            routes_with_state1,
            started,
        })
    }

    /// The refusal of an item whose run limit is full, or the failure of the
    /// read of the limit.
    async fn limit_full(
        &self,
        tx: &mut Transaction<'_>,
        meta: &ResolvedWorkflowItem,
        run_limit_id: i32,
        limit_key_digest: Uuid,
    ) -> StartWorkflowError {
        // The version row names the limit of every limited workflow (foreign
        // key to `perennial_run_limits`, whose name is NOT NULL).
        let Some(limit_name) = meta.run_limit_name.clone() else {
            let limit = format!(
                "run limit {run_limit_id} of workflow start item {}",
                meta.index
            );
            return broker(ContractBreach::fact_missing(limit, "name"));
        };
        match read_run_limit_max_open(tx, self.log, run_limit_id, self.deadline).await {
            Ok(max_open) => StartWorkflowError::RunLimitFull {
                item_index: meta.index,
                run_limit_id,
                limit_name,
                limit_key_digest,
                max_open,
            },
            Err(failed_read) => failed_read,
        }
    }
}

/// The entry of an item that holds a place of its run limit: claimable from
/// the later of its due time and the arrival time, or at its run deadline
/// when that comes first ([`first_wake_up_due`]).
fn held_row(meta: &ResolvedWorkflowItem, limit_id: i32, from: DateTime<Utc>) -> PreparedInsertRow {
    let may_run_from = from.max(meta.due_at);
    PreparedInsertRow {
        item_index: meta.index,
        entry_due_at: first_wake_up_due(may_run_from, meta.deadline),
        arrives_at: None,
        parked_at: None,
        limit_wait_seq: None,
        entry_deadline: None,
        state: 1,
        disposition: StartLimitDisposition::HoldsPlace {
            run_limit_id: limit_id,
            may_run_from,
        },
    }
}

/// The entry of an item in the wait line of its run limit.
fn waiting_row(
    meta: &ResolvedWorkflowItem,
    limit_id: i32,
    wait_seq: i64,
    db_now: DateTime<Utc>,
) -> PreparedInsertRow {
    PreparedInsertRow {
        item_index: meta.index,
        entry_due_at: meta.due_at,
        arrives_at: None,
        parked_at: Some(db_now),
        limit_wait_seq: Some(wait_seq),
        entry_deadline: meta.deadline,
        state: 6,
        disposition: StartLimitDisposition::WaitingForPlace {
            run_limit_id: limit_id,
            wait_seq,
        },
    }
}

impl EngineRun {
    /// Writes the runs with their feed event and their wake-up entries, then
    /// owes the notices of the routes that have a state-1 entry and the notice
    /// of the runs that arrive at their limit when they are due. Gives those
    /// routes.
    async fn write_rows(
        &self,
        tx: &mut Transaction<'_>,
        items: &[PreparedWorkflowStart],
        resolved: &[ResolvedWorkflowItem],
        plan: &RowPlan,
        lineage: StartLineage,
    ) -> Result<Vec<i32>, StartWorkflowError> {
        if let Err(failure) = execute_insert_in(
            tx,
            self.log,
            items,
            resolved,
            &plan.rows,
            lineage,
            self.deadline,
        )
        .await
        {
            return Err(insert_failure(
                OwnTransactionError::Statement(failure),
                &plan.rows,
                items,
            ));
        }
        let mut own = crate::history::rerun::caller::OwnTransaction::new(tx, self.deadline);
        let routes: Vec<i32> = plan.routes_with_state1.iter().copied().collect();
        let notices = StartNotices::of(&routes, plan.runs_to_arrive());
        if !notices.is_empty() {
            let owe =
                owe_notices_statement(notices).unwrap_or_else(|refused| built_wrongly(&refused));
            let owed = own.run(&owe).await.map_err(own_failure)?;
            let _owed = owed
                .in_shape_of(&owe)
                .map_err(|refused| owed_row_refused(owe.name(), refused))?;
        }
        // A single item has no later arrival that can give it a place.
        if plan.rows.len() > 1 {
            let waiting = plan
                .rows
                .iter()
                .filter(|row| row.state == 6)
                .map(|row| items[row.item_index].workflow_run_id)
                .collect();
            let arrived = ArrivedWaiting::WorkflowRuns(waiting);
            let _promoted = move_promoted_entries_in(tx, self.log, &arrived, self.deadline)
                .await
                .map_err(broker)?;
        }
        Ok(routes)
    }
}

/// A statement that this module built does not fit its own declaration: a
/// defect of this module.
fn built_wrongly(refused: &crate::history::rerun::CallerStatementRefused) -> ! {
    panic!("a root workflow start built a statement that does not fit its declaration: {refused}")
}

/// The failure of an answer of the statement `statement` on the engine's own
/// transaction that does not fit the statement: a row decode error of it, as
/// for every other row of this transaction that does not fit its reader. No
/// row is [`RowDecodeError::NoRow`]; every other misfit, 2 or more rows too,
/// names itself in [`RowDecodeError::Shape`].
fn owed_row_refused(statement: &'static str, refused: CallerRowRefused) -> StartWorkflowError {
    match refused {
        CallerRowRefused::OneRowStatementGaveNoRow { .. } => {
            broker(RowDecodeError::NoRow { statement })
        }
        misfit @ (CallerRowRefused::OneRowStatementGaveRows { .. }
        | CallerRowRefused::NoSuchColumn { .. }
        | CallerRowRefused::CountMismatch { .. }
        | CallerRowRefused::TypeMismatch { .. }
        | CallerRowRefused::ResultOfAnotherShape { .. }
        | CallerRowRefused::MoreRowsThanBound { .. }) => broker(RowDecodeError::Shape {
            statement,
            reason: misfit.to_string(),
        }),
    }
}

/// The failure of a statement on the engine's own transaction.
fn own_failure(error: OwnTransactionError) -> StartWorkflowError {
    match error {
        OwnTransactionError::Statement(failure) => broker(failure),
        OwnTransactionError::RowDecode(decode) => broker(decode),
    }
}

/// The failure of the insert of the runs: a run id that exists already, or a
/// failed statement.
fn insert_failure(
    error: OwnTransactionError,
    rows: &[PreparedInsertRow],
    items: &[PreparedWorkflowStart],
) -> StartWorkflowError {
    match &error {
        OwnTransactionError::Statement(failure) if is_unique_violation(failure) => {
            StartWorkflowError::WorkflowRunIdConflict {
                workflow_run_id: rows
                    .first()
                    .map_or_else(Uuid::nil, |row| items[row.item_index].workflow_run_id),
            }
        }
        OwnTransactionError::Statement(_) | OwnTransactionError::RowDecode(_) => own_failure(error),
    }
}

#[cfg(test)]
mod owed_row_tests {
    use super::*;

    #[test]
    fn a_wrong_count_of_rows_of_the_owe_statement_is_a_row_decode_error_of_it() {
        let no_row = owed_row_refused(
            "wf_start_owe_notices",
            CallerRowRefused::OneRowStatementGaveNoRow {
                statement: "wf_start_owe_notices",
            },
        );
        assert!(
            matches!(
                no_row,
                StartWorkflowError::Broker(BrokerError::RowDecode(RowDecodeError::NoRow {
                    statement: "wf_start_owe_notices"
                }))
            ),
            "{no_row:?}"
        );
        let two_rows = owed_row_refused(
            "wf_start_owe_notices",
            CallerRowRefused::OneRowStatementGaveRows {
                statement: "wf_start_owe_notices",
                given: 2,
            },
        );
        let StartWorkflowError::Broker(BrokerError::RowDecode(RowDecodeError::Shape {
            statement,
            reason,
        })) = &two_rows
        else {
            panic!("2 rows are a shape error of the statement: {two_rows:?}");
        };
        assert_eq!(*statement, "wf_start_owe_notices");
        assert_eq!(
            reason,
            "statement `wf_start_owe_notices` gives one row; the driver gave 2"
        );
    }
}
