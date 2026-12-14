//! The read of the end of a task run: two statements in autocommit, none of
//! them in a transaction and none of them a savepoint.
//!
//! 1. The live probe: the run is in the attempt queue, with its definition
//!    name from the same statement.
//! 2. The end probe of the leaf of each candidate class: the end row joined
//!    with the task run row and the definition name. A leaf that does not
//!    exist fails only its own statement.
//!
//! The two statements need no common snapshot: a run leaves the attempt queue
//! and gains its end row in one transaction, so a run that the first
//! statement does not find live and that has ended shows its end to the
//! second one. A run that is neither live nor ended is absent, and the
//! absence is classified from the partition ranges as the readers of a run
//! classify it.
//!
//! The classes to probe come from the pool's cache of retention classes. When
//! the cached list of the family holds no end of the run, the family is read
//! again before the run is called absent: a class that was written after the
//! cache was filled holds the run.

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

use super::step_values::{
    apply_step_values, read_step_outcome_on, step_run_values, values_source_of, StepValuesSource,
};
use super::{
    classify_absent_task_run_on, decode_col, decode_live_attempt_row, decode_task_run_end_row,
    retention_family_of_task_run_id, TaskReadError, HISTORY_READS_CHECKOUT_TAG,
    LOAD_FAMILY_RETENTION_CLASSES, PROBE_ATTEMPT_QUEUE_BY_ID,
};
use crate::broker::claims::{is_undefined_table, load_classes_on, retention_leaf_name};
use crate::broker::claims::{retention_meta_of, RetentionClassMeta};
use crate::broker::core_rows::{
    checkout_batch, column, first_row, query_on, query_unnamed_on, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::registries::RetentionFamily;
use crate::broker::retention_class_cache::CachedClass;
use crate::broker::value_tree_root::{owner_root_of_facts_on, TaskRunTreeFacts};
use crate::core::history::reads::{
    TaskAbsenceReason, TaskEndRead, TaskReadOutcome, TaskRunEndRecord,
};
use crate::core::value_codec::{CodecRoot, ValueCodec};
use crate::db::{CorePool, ParameterType, PooledConnection, WorkDeadline};

const END_PROBE_STATEMENT: &str = "history_reads_task_run_end_probe";

/// The definition that a read expects the run to have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpectedTaskName<'a> {
    /// Any definition.
    Any,
    /// The task with this name.
    Named(&'a str),
}

impl ExpectedTaskName<'_> {
    /// Whether a run of the task `found` is the run that is expected. Pure.
    fn accepts(self, found: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Named(expected) => expected == found,
        }
    }
}

/// What the read of the end of a run found, once the definition was checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CheckedEndRead {
    /// A run of the expected definition, live or ended.
    Read(TaskEndRead),
    /// A run of another definition. None of its values was read.
    OfAnotherDefinition { found_name: String },
}

/// The end probe of one class: the end row, the run row and the name.
pub(crate) fn build_task_run_end_probe_sql(ends_leaf: &str, runs_leaf: &str) -> String {
    format!(
        "SELECT \
             e.task_run_id, e.retention_class_id, e.xact_id, e.origin, \
             e.outcome, e.ended_by, e.ended_at, \
             e.final_attempt, e.claims, e.worker_id, e.claim_generation, \
             e.claimed_at, e.began_at, e.ended_how, e.exit_kind, e.exit_value, \
             e.error_code_id, ec.code AS error_code, e.error_message, \
             e.result, e.error_data, \
             tn.name AS task_name, t.workflow_run_id, t.rerun_root_task_run_id, t.step_seq \
         FROM horsies.{ends_leaf} e \
         LEFT JOIN horsies.horsies_error_codes ec ON ec.error_code_id = e.error_code_id \
         LEFT JOIN horsies.{runs_leaf} t \
           ON t.id = e.task_run_id AND t.retention_class_id = e.retention_class_id \
         LEFT JOIN horsies.horsies_task_names tn ON tn.task_name_id = t.task_name_id \
         WHERE e.task_run_id = $1 AND e.retention_class_id = $2"
    )
}

/// What one probe of the end of one class found.
enum ClassProbe {
    /// The class holds an end of the run, or the run is of another definition.
    Answered(CheckedEndRead),
    /// The class holds no end row of the run.
    NoEnd,
    /// The leaf of the class does not exist.
    MissingLeaf,
}

/// What a read of the end holds that does not change from class to class.
struct EndReadRequest<'a> {
    log: StatementLog,
    deadline: WorkDeadline,
    task_run_id: Uuid,
    expected: ExpectedTaskName<'a>,
    codec: Option<&'a dyn ValueCodec>,
    codec_root_override: Option<CodecRoot>,
}

/// Probes the end of a task run: live, ended, or absent. Checks out a pooled
/// connection only for the duration of this momentary probe.
///
/// Errors: the failed statements, a stored row outside its contract, and a
/// value that the codec cannot read. A run of another definition than
/// `expected` answers [`CheckedEndRead::OfAnotherDefinition`] before any of its
/// values is decoded.
pub(crate) async fn read_task_run_end_checked(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    known_retention_class_id: Option<i16>,
    codec: Option<&dyn ValueCodec>,
    codec_root_override: Option<CodecRoot>,
    expected: ExpectedTaskName<'_>,
) -> Result<TaskReadOutcome<CheckedEndRead>, TaskReadError> {
    let Some(family) = retention_family_of_task_run_id(task_run_id) else {
        return Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason: TaskAbsenceReason::RunNotFound,
        });
    };
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &HISTORY_READS_CHECKOUT_TAG, deadline).await?;
    let request = EndReadRequest {
        log,
        deadline,
        task_run_id,
        expected,
        codec,
        codec_root_override,
    };
    if let Some(live) = probe_live(&mut conn, &request, known_retention_class_id).await? {
        return Ok(TaskReadOutcome::Found(live));
    }
    let mut missing_leaf_classes = HashSet::new();
    if let Some(ended) = probe_ends(
        &mut conn,
        &request,
        family,
        known_retention_class_id,
        &mut missing_leaf_classes,
    )
    .await?
    {
        return Ok(TaskReadOutcome::Found(ended));
    }
    let reason = classify_absent_task_run_on(
        &mut conn,
        log,
        family,
        task_run_id,
        known_retention_class_id,
        &missing_leaf_classes,
        deadline,
    )
    .await?;
    Ok(TaskReadOutcome::Absent {
        task_run_id,
        reason,
    })
}

/// The first statement: the run in the attempt queue, if it is there.
async fn probe_live(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    known_retention_class_id: Option<i16>,
) -> Result<Option<CheckedEndRead>, BrokerError> {
    let statement = &PROBE_ATTEMPT_QUEUE_BY_ID;
    let rows = query_on(
        conn,
        request.log,
        &statement.bind().value(&request.task_run_id).finish(),
        request.deadline,
    )
    .await?;
    let Some(live_row) = first_row(rows) else {
        return Ok(None);
    };
    let (live_class_id, live_facts) = decode_live_attempt_row(&live_row)?;
    if known_retention_class_id.is_some_and(|known| known != live_class_id) {
        return Ok(None);
    }
    let name: String = decode_col(&live_row, statement.name(), "task_name")?;
    Ok(Some(match request.expected.accepts(&name) {
        true => CheckedEndRead::Read(TaskEndRead::Pending {
            retention_class_id: live_class_id,
            state: live_facts,
        }),
        false => CheckedEndRead::OfAnotherDefinition { found_name: name },
    }))
}

/// The second statement, for each candidate class: the end of the run.
async fn probe_ends(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    family: RetentionFamily,
    known_retention_class_id: Option<i16>,
    missing_leaf_classes: &mut HashSet<i16>,
) -> Result<Option<CheckedEndRead>, TaskReadError> {
    let candidates = candidate_classes(conn, request, family, known_retention_class_id).await?;
    let mut tried: HashSet<i16> = HashSet::with_capacity(candidates.classes.len());
    for (class_id, meta) in candidates.classes {
        tried.insert(class_id);
        match probe_class(conn, request, class_id, meta).await? {
            ClassProbe::Answered(read) => return Ok(Some(read)),
            ClassProbe::NoEnd => {}
            ClassProbe::MissingLeaf => {
                missing_leaf_classes.insert(class_id);
            }
        }
    }
    if !candidates.may_miss_new_classes {
        return Ok(None);
    }
    for (class_id, class) in load_family_on(conn, request, family).await? {
        if !tried.insert(class_id) {
            continue;
        }
        match probe_class(conn, request, class_id, class.meta).await? {
            ClassProbe::Answered(read) => return Ok(Some(read)),
            ClassProbe::NoEnd => {}
            ClassProbe::MissingLeaf => {
                missing_leaf_classes.insert(class_id);
            }
        }
    }
    Ok(None)
}

/// The classes to probe, in ascending class order.
struct CandidateClasses {
    classes: Vec<(i16, RetentionClassMeta)>,
    /// Whether the classes came from a list that a later class can be missing
    /// from (the cached list of a family).
    may_miss_new_classes: bool,
}

async fn candidate_classes(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    family: RetentionFamily,
    known_retention_class_id: Option<i16>,
) -> Result<CandidateClasses, BrokerError> {
    if let Some(class_id) = known_retention_class_id {
        let found = load_classes_on(conn, request.log, &[class_id], request.deadline).await?;
        let classes = found
            .get(&class_id)
            .filter(|class| class.family == family)
            .map(|class| (class_id, class.meta))
            .into_iter()
            .collect();
        return Ok(CandidateClasses {
            classes,
            may_miss_new_classes: false,
        });
    }
    if let Some(listed) = conn.retention_class_cache().family(family) {
        return Ok(CandidateClasses {
            classes: listed
                .into_iter()
                .map(|(id, class)| (id, class.meta))
                .collect(),
            may_miss_new_classes: true,
        });
    }
    let read = load_family_on(conn, request, family).await?;
    Ok(CandidateClasses {
        classes: read
            .into_iter()
            .map(|(id, class)| (id, class.meta))
            .collect(),
        may_miss_new_classes: false,
    })
}

/// Reads every class of `family` and keeps the list in the cache of the pool.
async fn load_family_on(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    family: RetentionFamily,
) -> Result<Vec<(i16, CachedClass)>, BrokerError> {
    let statement = &LOAD_FAMILY_RETENTION_CLASSES;
    let family_code = family.as_i16();
    let all_classes: Option<i16> = None;
    let rows = query_on(
        conn,
        request.log,
        &statement
            .bind()
            .value(&family_code)
            .value(&all_classes)
            .finish(),
        request.deadline,
    )
    .await?;
    let mut read = Vec::with_capacity(rows.len());
    for row in &rows {
        let class_id: i16 = column(row, statement, "retention_class_id")?;
        let kind: i16 = column(row, statement, "kind")?;
        let leaf_days: Option<i16> = column(row, statement, "leaf_days")?;
        let meta = retention_meta_of(statement.name(), class_id, kind, leaf_days)?;
        read.push((class_id, CachedClass { family, meta }));
    }
    conn.retention_class_cache().remember_family(family, &read);
    Ok(read)
}

/// The end probe of one class.
async fn probe_class(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    class_id: i16,
    meta: RetentionClassMeta,
) -> Result<ClassProbe, TaskReadError> {
    let task_run_id = request.task_run_id;
    let ends_leaf = retention_leaf_name("horsies_task_run_ends", task_run_id, class_id, meta)?;
    let runs_leaf = retention_leaf_name("horsies_task_runs", task_run_id, class_id, meta)?;
    let sql = build_task_run_end_probe_sql(&ends_leaf, &runs_leaf);
    let rows = match query_unnamed_on(
        conn,
        request.log,
        END_PROBE_STATEMENT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&task_run_id, &class_id],
        request.deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => return Ok(ClassProbe::MissingLeaf),
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };
    let Some(row) = first_row(rows) else {
        return Ok(ClassProbe::NoEnd);
    };
    let name: Option<String> = decode_col(&row, END_PROBE_STATEMENT, "task_name")?;
    let Some(name) = name else {
        return Err(BrokerError::HistoryReadContract(format!(
            "task run {task_run_id} has an end row and no row in {runs_leaf}"
        ))
        .into());
    };
    if !request.expected.accepts(&name) {
        return Ok(ClassProbe::Answered(CheckedEndRead::OfAnotherDefinition {
            found_name: name,
        }));
    }
    let facts = tree_facts_of_end_row(&row)?;
    let codec_root = codec_root_of_end_row(conn, request, class_id, meta, facts).await?;
    let mut end = decode_task_run_end_row(&row, request.codec, codec_root)?;
    complete_step_end(conn, request, class_id, meta, facts, codec_root, &mut end).await?;
    Ok(ClassProbe::Answered(CheckedEndRead::Read(
        TaskEndRead::Ended(Box::new(end)),
    )))
}

/// The tree facts of the run of the end probe row `row`.
fn tree_facts_of_end_row(row: &crate::db::Row) -> Result<TaskRunTreeFacts, BrokerError> {
    Ok(TaskRunTreeFacts {
        workflow_run_id: decode_col(row, END_PROBE_STATEMENT, "workflow_run_id")?,
        rerun_root_task_run_id: decode_col(row, END_PROBE_STATEMENT, "rerun_root_task_run_id")?,
        step_seq: decode_col(row, END_PROBE_STATEMENT, "step_seq")?,
    })
}

/// Puts the values of a step task run, which its step stores, into its end.
async fn complete_step_end(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    class_id: i16,
    meta: RetentionClassMeta,
    facts: TaskRunTreeFacts,
    codec_root: CodecRoot,
    end: &mut TaskRunEndRecord,
) -> Result<(), TaskReadError> {
    match values_source_of(end, facts)? {
        StepValuesSource::EndRow => Ok(()),
        StepValuesSource::OutcomeRow(owner) => {
            let row = read_step_outcome_on(
                conn,
                request.log,
                request.task_run_id,
                owner,
                class_id,
                meta,
                request.deadline,
            )
            .await?;
            let values = step_run_values(
                request.task_run_id,
                end.outcome,
                &row,
                request.codec,
                codec_root,
            )?;
            apply_step_values(end, values);
            Ok(())
        }
    }
}

/// The codec root of the run whose tree facts are `facts`: the root that the
/// caller supplied, or the root that the facts give (one more statement for a
/// run that a workflow run owns).
async fn codec_root_of_end_row(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    class_id: i16,
    meta: RetentionClassMeta,
    facts: TaskRunTreeFacts,
) -> Result<CodecRoot, BrokerError> {
    if let Some(supplied) = request.codec_root_override {
        return Ok(supplied);
    }
    owner_root_of_facts_on(
        conn,
        request.log,
        request.task_run_id,
        class_id,
        meta,
        facts,
        request.deadline,
    )
    .await
}
