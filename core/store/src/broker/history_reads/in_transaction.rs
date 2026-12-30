//! The reads of a task run in the open transaction of a caller, and the looks
//! at its rows that they share with the reads of a pool.
//!
//! A database step of a durable function holds a connection of its pool, and
//! in an isolated child process it is the only one. So a call of the step
//! reads a task run on the transaction of the step:
//! [`read_task_run_detail_in`], [`read_task_run_input_in`] and
//! [`read_task_run_definition_in`]. The relay of an app database reads the
//! source of a rerun in the same way, in the transaction that applies the call.
//!
//! That transaction is at `READ COMMITTED`: each statement has its own
//! snapshot. The detail read has the order that is right there: the run row,
//! then the attempt queue, then the end. A run leaves the queue in the
//! transaction that writes its end, so a run that is not in the queue any more
//! shows its end to the next statement. The run of an inline step is never in
//! the queue: [`look_out_of_queue_in`] has the order for it. An absent run is
//! classified by a statement after the looks at the leaves. In a
//! `REPEATABLE READ` transaction every statement has the one snapshot, and the
//! reads are right too.
//!
//! A leaf that does not exist fails only its own statement, inside a
//! savepoint: the transaction of the caller stays usable.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;

use uuid::Uuid;

use super::inline_attempt::InlineLook;
use super::{
    absence_in, build_task_run_by_id_sql, build_task_run_definition_by_id_sql,
    build_task_run_end_by_id_sql, build_task_run_input_by_id_sql, complete_step_end_in, decode_col,
    decode_live_attempt_row, decode_task_run_end_row, decode_task_run_row, decode_value_with_codec,
    hook_input_in, inline_attempt, load_candidate_classes_in, probe_leaf_with_savepoint,
    ranges_seen, retention_family_of_task_run_id, step_owner_of, tree_root_in, EndedRunInClass,
    LeafQueryOutcome, TaskReadError, PROBE_ATTEMPT_QUEUE_BY_ID, PROBE_COVERING_RANGES,
};
use crate::broker::claims::retention_leaf_name;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{first_row, query_in, query_unnamed_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::value_tree_root::TaskRunTreeFacts;
use crate::history::reads::{
    LiveAttemptFacts, TaskAbsenceReason, TaskInputRead, TaskReadOutcome, TaskRunDetail,
    TaskRunLifecycleState, TaskRunRecord,
};
use crate::workflow_engine::hooks::model::HookRun;
use crate::workflow_engine::hooks::resolve::StoredHookInput;
use crate::workflow_engine::stored_input::{StoredInputForm, StoredTaskInputOwner};
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::{ParameterType, Row, SizedValue, Transaction, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_model::core::value_codec::{CodecRoot, ValueCodec};

/// The statement label of the read of a stored input.
const INPUT_READ: &str = "history_reads_task_run_input_by_id";

/// The statement label of the read of the name of the task of a run.
const DEFINITION_READ: &str = "history_reads_task_run_definition";

/// The statement label of the look for the end of a run.
pub const END_READ: &str = "history_reads_task_run_end_by_id";

/// Which task run a read wants, and how the read decodes its values.
#[derive(Clone, Copy)]
pub struct TaskRunRead<'a> {
    pub task_run_id: Uuid,
    /// The retention class of the run. `None`: the caller does not know it,
    /// and the read looks at each class of the family of the id.
    pub known_retention_class_id: Option<i16>,
    pub codec: Option<&'a dyn ValueCodec>,
    /// The codec root of the values, in place of the root that the rows of the
    /// run give (`None`).
    pub codec_root_override: Option<CodecRoot>,
}

impl TaskRunRead<'_> {
    /// The outcome of a read that found no run. Pure.
    pub const fn absent<T>(&self, reason: TaskAbsenceReason) -> TaskReadOutcome<T> {
        TaskReadOutcome::Absent {
            task_run_id: self.task_run_id,
            reason,
        }
    }
}

/// A retention class with the facts that name its leaves.
type Class = (i16, RetentionClassMeta);

/// What a look for a task run in the leaves of its candidate classes found.
pub(super) enum RunLook<T> {
    Found(T),
    /// No candidate class holds the run. With the classes whose leaf does not
    /// exist.
    NotFound {
        missing_leaf_classes: HashSet<i16>,
    },
}

/// Reads the detail of a task run in the open transaction `tx`, as
/// [`read_task_run_detail`](super::read_task_run_detail) does on a pool. Reads
/// only, and does not end `tx`.
///
/// Errors: a failed statement (`tx` is then aborted), a stored row outside its
/// contract, a value that the codec cannot read.
pub async fn read_task_run_detail_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    read: TaskRunRead<'_>,
    deadline: WorkDeadline,
) -> Result<TaskReadOutcome<TaskRunDetail>, TaskReadError> {
    let Some(family) = retention_family_of_task_run_id(read.task_run_id) else {
        return Ok(read.absent(TaskAbsenceReason::RunNotFound));
    };
    let found = look_for_detail_in_order(tx, log, family, read, deadline).await?;
    outcome_in(tx, log, family, read, found, deadline).await
}

/// Reads the stored input of a task run in the open transaction `tx`, as
/// [`read_task_run_input`](super::read_task_run_input) does on a pool. Reads
/// only, and does not end `tx`.
///
/// Errors: as [`read_task_run_detail_in`].
pub async fn read_task_run_input_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    read: TaskRunRead<'_>,
    deadline: WorkDeadline,
) -> Result<TaskReadOutcome<TaskInputRead>, TaskReadError> {
    let Some(family) = retention_family_of_task_run_id(read.task_run_id) else {
        return Ok(read.absent(TaskAbsenceReason::RunNotFound));
    };
    let found = look_for_input_in(tx, log, family, read, deadline).await?;
    outcome_in(tx, log, family, read, found, deadline).await
}

/// Reads the name of the task of a task run in the open transaction `tx`, as
/// [`read_task_run_definition`](super::read_task_run_definition) does on a
/// pool. Reads only, and does not end `tx`.
///
/// Errors: a failed statement; `tx` is then aborted.
pub async fn read_task_run_definition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<TaskReadOutcome<String>, TaskReadError> {
    let read = TaskRunRead {
        task_run_id,
        known_retention_class_id: None,
        codec: None,
        codec_root_override: None,
    };
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(read.absent(TaskAbsenceReason::RunNotFound));
    };
    let found = look_for_definition_in(tx, log, family, task_run_id, deadline).await?;
    outcome_in(tx, log, family, read, found, deadline).await
}

/// Looks for the name of the task of a run in each class of `family`.
pub(super) async fn look_for_definition_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<RunLook<String>, TaskReadError> {
    let mut missing_leaf_classes = HashSet::new();
    let candidates = load_candidate_classes_in(tx, log, family, None, deadline).await?;
    for (class_id, meta) in candidates {
        let leaf = retention_leaf_name("perennial_task_runs", task_run_id, class_id, meta)?;
        let sql = build_task_run_definition_by_id_sql(&leaf);
        let statement = DEFINITION_READ;
        match probe_leaf_with_savepoint(tx, log, statement, &sql, task_run_id, class_id, deadline)
            .await?
        {
            LeafQueryOutcome::MissingLeaf => {
                missing_leaf_classes.insert(class_id);
            }
            LeafQueryOutcome::Rows(rows) => {
                if let Some(row) = rows.first() {
                    return Ok(RunLook::Found(decode_col(row, statement, "task_name")?));
                }
            }
        }
    }
    Ok(RunLook::NotFound {
        missing_leaf_classes,
    })
}

/// The outcome of the look `found` in `tx`. An absent run is classified by the
/// id range that covers its id, in a statement after the look.
async fn outcome_in<T>(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    read: TaskRunRead<'_>,
    found: RunLook<T>,
    deadline: WorkDeadline,
) -> Result<TaskReadOutcome<T>, TaskReadError> {
    let missing_leaf_classes = match found {
        RunLook::Found(value) => return Ok(TaskReadOutcome::Found(value)),
        RunLook::NotFound {
            missing_leaf_classes,
        } => missing_leaf_classes,
    };
    let family_code = family.as_i16();
    let bound = PROBE_COVERING_RANGES
        .bind()
        .value(&family_code)
        .value(&read.known_retention_class_id)
        .value(&read.task_run_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    let ranges = ranges_seen(&rows, read.task_run_id, &missing_leaf_classes)?;
    let reason = absence_in(tx, log, &ranges, deadline).await?;
    Ok(read.absent(reason))
}

/// Looks for the detail of the run of `read` in the order that is right at
/// `READ COMMITTED` (see the module documentation).
async fn look_for_detail_in_order(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    read: TaskRunRead<'_>,
    deadline: WorkDeadline,
) -> Result<RunLook<TaskRunDetail>, TaskReadError> {
    let mut missing_leaf_classes = HashSet::new();
    let candidates =
        load_candidate_classes_in(tx, log, family, read.known_retention_class_id, deadline).await?;
    for class in candidates {
        let run = match run_row_in(tx, log, read, class, deadline).await? {
            RunRowLook::Found(run) => run,
            RunRowLook::NoRow => continue,
            RunRowLook::MissingLeaf => {
                missing_leaf_classes.insert(class.0);
                continue;
            }
        };
        let state = match live_attempt_in(tx, log, read.task_run_id, deadline).await? {
            Some((_class_id, live)) => StateLook::Found(TaskRunLifecycleState::Live(live)),
            None => state_out_of_queue_in(tx, log, read, &run, class, deadline).await?,
        };
        match state {
            StateLook::Found(state) => {
                return Ok(RunLook::Found(TaskRunDetail { run: *run, state }))
            }
            StateLook::MissingLeaf => {
                missing_leaf_classes.insert(class.0);
                break;
            }
        }
    }
    Ok(RunLook::NotFound {
        missing_leaf_classes,
    })
}

/// Looks for the detail of the run of `read` in the one snapshot of the
/// `REPEATABLE READ` transaction `tx`. The attempt queue comes first: it names
/// the class of a live run.
pub(super) async fn look_for_detail_in_snapshot(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    read: TaskRunRead<'_>,
    deadline: WorkDeadline,
) -> Result<RunLook<TaskRunDetail>, TaskReadError> {
    let mut missing_leaf_classes = HashSet::new();
    let live = live_attempt_in(tx, log, read.task_run_id, deadline)
        .await?
        .filter(|(live_class, _live)| {
            read.known_retention_class_id
                .is_none_or(|known| known == *live_class)
        });
    if let Some((live_class, live)) = live {
        let classes =
            load_candidate_classes_in(tx, log, family, Some(live_class), deadline).await?;
        if let Some(&class) = classes.first() {
            match run_row_in(tx, log, read, class, deadline).await? {
                RunRowLook::Found(run) => {
                    let state = TaskRunLifecycleState::Live(live);
                    return Ok(RunLook::Found(TaskRunDetail { run: *run, state }));
                }
                RunRowLook::NoRow => {}
                RunRowLook::MissingLeaf => {
                    missing_leaf_classes.insert(class.0);
                }
            }
        }
    }
    let candidates =
        load_candidate_classes_in(tx, log, family, read.known_retention_class_id, deadline).await?;
    for class in candidates {
        let run = match run_row_in(tx, log, read, class, deadline).await? {
            RunRowLook::Found(run) => run,
            RunRowLook::NoRow => continue,
            RunRowLook::MissingLeaf => {
                missing_leaf_classes.insert(class.0);
                continue;
            }
        };
        match state_out_of_queue_in(tx, log, read, &run, class, deadline).await? {
            StateLook::Found(state) => {
                return Ok(RunLook::Found(TaskRunDetail { run: *run, state }))
            }
            StateLook::MissingLeaf => {
                missing_leaf_classes.insert(class.0);
                break;
            }
        }
    }
    Ok(RunLook::NotFound {
        missing_leaf_classes,
    })
}

/// The attempt of a task run in the attempt queue, with the retention class of
/// the run. `None`: the run is not in the queue.
async fn live_attempt_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<Option<(i16, LiveAttemptFacts)>, BrokerError> {
    let bound = PROBE_ATTEMPT_QUEUE_BY_ID
        .bind()
        .value(&task_run_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    match first_row(rows) {
        Some(row) => decode_live_attempt_row(&row).map(Some),
        None => Ok(None),
    }
}

/// What the look for the row of a task run in one class found.
enum RunRowLook {
    Found(Box<TaskRunRecord>),
    /// The class holds no row of the run.
    NoRow,
    /// The leaf of the class does not exist.
    MissingLeaf,
}

/// Looks for the row of the run of `read` in the leaf of `class`.
#[compiled_once]
async fn run_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    read: TaskRunRead<'_>,
    (class_id, meta): Class,
    deadline: WorkDeadline,
) -> Result<RunRowLook, TaskReadError> {
    let leaf = retention_leaf_name("perennial_task_runs", read.task_run_id, class_id, meta)?;
    let sql = build_task_run_by_id_sql(&leaf);
    let found = probe_leaf_with_savepoint(
        tx,
        log,
        "history_reads_task_run_by_id",
        &sql,
        read.task_run_id,
        class_id,
        deadline,
    )
    .await?;
    let rows = match found {
        LeafQueryOutcome::MissingLeaf => return Ok(RunRowLook::MissingLeaf),
        LeafQueryOutcome::Rows(rows) => rows,
    };
    match rows.first() {
        Some(row) => {
            let run = decode_task_run_row(row, read.codec)?;
            Ok(RunRowLook::Found(Box::new(run)))
        }
        None => Ok(RunRowLook::NoRow),
    }
}

/// What the look for the state of a task run that is not in the attempt queue
/// found.
enum StateLook {
    Found(TaskRunLifecycleState),
    /// The leaf of the ends of the class does not exist.
    MissingLeaf,
}

/// The state of the task run `run` of `class`, which is not in the attempt
/// queue: its end, or the live attempt of an inline step task run.
///
/// Errors: as [`read_task_run_detail_in`]. A run with no end that is no inline
/// step task run is a defect of the stored data
/// ([`BrokerError::ReadContract`]).
async fn state_out_of_queue_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    read: TaskRunRead<'_>,
    run: &TaskRunRecord,
    (class_id, meta): Class,
    deadline: WorkDeadline,
) -> Result<StateLook, TaskReadError> {
    let task_run_id = read.task_run_id;
    let facts = TaskRunTreeFacts {
        workflow_run_id: run.workflow_run_id,
        rerun_root_task_run_id: run.rerun_root_task_run_id,
        step_seq: run.step_seq,
    };
    let class = (class_id, meta);
    let leaf = EndsLeaf::MayBeMissing;
    let end_row = match look_out_of_queue_in(tx, log, run, class, facts, leaf, deadline).await? {
        OutOfQueue::Ended(end_row) => end_row,
        OutOfQueue::Live(live) => {
            return Ok(StateLook::Found(TaskRunLifecycleState::Live(live)));
        }
        OutOfQueue::MissingLeaf => return Ok(StateLook::MissingLeaf),
    };
    let codec_root = match read.codec_root_override {
        Some(root) => root,
        None => tree_root_in(tx, log, task_run_id, class_id, meta, facts, deadline).await?,
    };
    let mut end = decode_task_run_end_row(&end_row, read.codec, codec_root)?;
    let owned = EndedRunInClass {
        task_run_id,
        class_id,
        meta,
        facts,
        codec_root,
    };
    complete_step_end_in(tx, log, &owned, &mut end, read.codec, deadline).await?;
    let state = TaskRunLifecycleState::Ended(Box::new(end));
    Ok(StateLook::Found(state))
}

/// Whether the caller knows that the leaf of the ends of a class exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EndsLeaf {
    /// The caller looked at the leaves of the class in the same transaction.
    Exists,
    /// Retention may have dropped it: the look runs inside a savepoint.
    MayBeMissing,
}

/// What a task run that is not in the attempt queue shows.
pub(super) enum OutOfQueue {
    /// The row of its end.
    Ended(Row),
    /// The attempt of its inline step runs, or waits for its retry.
    Live(LiveAttemptFacts),
    /// The leaf of the ends of its class does not exist.
    MissingLeaf,
}

/// Looks for the end of the task run `run` of `class`, which is not in the
/// attempt queue, and for the attempt of its inline step.
///
/// The attempt of an inline step ends in the transaction that clears the live
/// facts of its step. In a `READ COMMITTED` transaction it can end after the
/// look for the end and before the look at the step. The look at the step says
/// so ([`InlineLook::Ended`]), and the look for the end comes a second time. An
/// end never goes away: one more look is enough.
///
/// Errors: a failed statement; a run with no end that is no inline step task
/// run, or whose step holds no attempt, is a defect of the stored data
/// ([`BrokerError::ReadContract`]).
pub(super) async fn look_out_of_queue_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: &TaskRunRecord,
    class: Class,
    facts: TaskRunTreeFacts,
    leaf: EndsLeaf,
    deadline: WorkDeadline,
) -> Result<OutOfQueue, BrokerError> {
    let task_run_id = run.task_run_id;
    match end_row_in(tx, log, task_run_id, class, leaf, deadline).await? {
        EndRowLook::Found(row) => return Ok(OutOfQueue::Ended(row)),
        EndRowLook::MissingLeaf => return Ok(OutOfQueue::MissingLeaf),
        EndRowLook::NoRow => {}
    }
    let owner = step_owner_of(task_run_id, facts)?;
    let (class_id, meta) = class;
    let look = inline_attempt::read_inline_attempt_in(
        tx,
        log,
        task_run_id,
        owner,
        class_id,
        meta,
        deadline,
    )
    .await?;
    match look {
        InlineLook::Attempt(attempt) => {
            let live = attempt.live_facts(run.due_at, run.deadline);
            Ok(OutOfQueue::Live(live))
        }
        InlineLook::Ended => match end_row_in(tx, log, task_run_id, class, leaf, deadline).await? {
            EndRowLook::Found(row) => Ok(OutOfQueue::Ended(row)),
            EndRowLook::MissingLeaf => Ok(OutOfQueue::MissingLeaf),
            EndRowLook::NoRow => {
                let run = format!("task run {task_run_id}");
                Err(ContractBreach::fact_missing(run, "end, which the look before saw").into())
            }
        },
    }
}

/// What the look for the end row of a task run in one class found.
enum EndRowLook {
    Found(Row),
    /// The class holds no end of the run.
    NoRow,
    /// The leaf of the ends of the class does not exist.
    MissingLeaf,
}

/// Looks for the end row of the task run `task_run_id` in the leaf of `class`.
#[compiled_once]
async fn end_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    task_run_id: Uuid,
    (class_id, meta): Class,
    leaf: EndsLeaf,
    deadline: WorkDeadline,
) -> Result<EndRowLook, BrokerError> {
    let ends = retention_leaf_name("perennial_task_run_ends", task_run_id, class_id, meta)?;
    let sql = build_task_run_end_by_id_sql(&ends);
    let rows = match leaf {
        EndsLeaf::Exists => {
            let types = [ParameterType::Uuid, ParameterType::Int2];
            let values: [&dyn SizedValue; 2] = [&task_run_id, &class_id];
            query_unnamed_in(tx, log, END_READ, &sql, &types, &values, deadline).await?
        }
        EndsLeaf::MayBeMissing => {
            let found =
                probe_leaf_with_savepoint(tx, log, END_READ, &sql, task_run_id, class_id, deadline)
                    .await?;
            match found {
                LeafQueryOutcome::MissingLeaf => return Ok(EndRowLook::MissingLeaf),
                LeafQueryOutcome::Rows(rows) => rows,
            }
        }
    };
    Ok(match first_row(rows) {
        Some(row) => EndRowLook::Found(row),
        None => EndRowLook::NoRow,
    })
}

/// Looks for the stored input of the run of `read` in the leaves of the
/// classes of `family`.
pub(super) async fn look_for_input_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    family: RetentionFamily,
    read: TaskRunRead<'_>,
    deadline: WorkDeadline,
) -> Result<RunLook<TaskInputRead>, TaskReadError> {
    let task_run_id = read.task_run_id;
    let mut missing_leaf_classes = HashSet::new();
    let candidates =
        load_candidate_classes_in(tx, log, family, read.known_retention_class_id, deadline).await?;
    for (class_id, meta) in candidates {
        let leaf = retention_leaf_name("perennial_task_runs", task_run_id, class_id, meta)?;
        let sql = build_task_run_input_by_id_sql(&leaf);
        let found =
            probe_leaf_with_savepoint(tx, log, INPUT_READ, &sql, task_run_id, class_id, deadline)
                .await?;
        match found {
            LeafQueryOutcome::MissingLeaf => {
                missing_leaf_classes.insert(class_id);
            }
            LeafQueryOutcome::Rows(rows) => {
                if let Some(row) = rows.first() {
                    let class = (class_id, meta);
                    let input = input_of_row_in(tx, log, read, class, row, deadline).await?;
                    return Ok(RunLook::Found(input));
                }
            }
        }
    }
    Ok(RunLook::NotFound {
        missing_leaf_classes,
    })
}

/// The stored input in `row`, a row of the input read of `class`, decoded under
/// the context of its stored form.
///
/// Errors: as [`read_task_run_detail_in`]. An unknown origin breaks the CHECK of
/// the row.
async fn input_of_row_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    read: TaskRunRead<'_>,
    (class_id, meta): Class,
    row: &Row,
    deadline: WorkDeadline,
) -> Result<TaskInputRead, TaskReadError> {
    let task_run_id = read.task_run_id;
    let origin_code: i16 = decode_col(row, INPUT_READ, "origin")?;
    let facts = TaskRunTreeFacts {
        workflow_run_id: decode_col(row, INPUT_READ, "workflow_run_id")?,
        rerun_root_task_run_id: decode_col(row, INPUT_READ, "rerun_root_task_run_id")?,
        step_seq: None,
    };
    let tree_root = tree_root_in(tx, log, task_run_id, class_id, meta, facts, deadline).await?;
    let schedule_name: Option<String> = decode_col(row, INPUT_READ, "schedule_name")?;
    let stored: Vec<u8> = decode_col(row, INPUT_READ, "input")?;
    let Some(origin) = TaskRunOrigin::from_db_code(origin_code) else {
        let run = format!("task run {task_run_id}");
        return Err(ContractBreach::outside_its_set(run, "origin", origin_code).into());
    };
    let owner = StoredTaskInputOwner {
        task_run_id,
        origin,
        tree_root,
        schedule_name: schedule_name.as_deref(),
    };
    let form = owner.input_form().map_err(BrokerError::from)?;
    let (input, codec_root) = match form {
        StoredInputForm::Value(context) => {
            let root = read.codec_root_override.unwrap_or(context.root);
            let input = decode_value_with_codec(read.codec, &stored, context.role, root)?;
            (input, root)
        }
        StoredInputForm::HookSubject => {
            let stored = StoredHookInput {
                hook_run: HookRun::Task(task_run_id),
                stored: &stored,
            };
            let input = hook_input_in(tx, log, stored, read.codec, deadline).await?;
            (input, read.codec_root_override.unwrap_or(tree_root))
        }
    };
    Ok(TaskInputRead {
        task_run_id,
        retention_class_id: class_id,
        codec_root,
        input,
    })
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_reads;
