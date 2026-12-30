//! The read of the end of a task run: two statements in autocommit, none of
//! them in a transaction and none of them a savepoint.
//!
//! 1. The live probe: the run is in the attempt queue, with its definition
//!    name from the same statement.
//! 2. The end probe of the leaf of each candidate class: the end row, and the
//!    task run row with the definition name, each if the class holds it. A
//!    leaf that does not exist fails only its own statement.
//!
//! The two statements need no common snapshot: a run leaves the attempt queue
//! and gains its end row in one transaction, so a run that the first
//! statement does not find live and that has ended shows its end to the
//! second one.
//!
//! A run that has its row and no end is open, also when the first statement
//! did not find it: the task run of an inline or a database step runs inside a
//! wake-up of its workflow run and never has an entry in the attempt queue.
//! The state read ([`read_task_run_detail`]) gives its live attempt, in a
//! transaction of its own.
//!
//! A run with no row is absent, and the absence is classified from the
//! partition ranges as the readers of a run classify it.
//!
//! The classes to probe come from the pool's cache of retention classes. When
//! the cached list of the family holds no row of the run, the family is read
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
    ended_run, read_task_run_detail, retention_family_of_task_run_id, TaskReadError,
    HISTORY_READS_CHECKOUT_TAG, LOAD_FAMILY_RETENTION_CLASSES, PROBE_ATTEMPT_QUEUE_BY_ID,
};
use crate::broker::claims::retention_meta_of;
use crate::broker::claims::{is_undefined_table, load_classes_on, retention_leaf_name};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, first_row, read_on, read_unnamed_on, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::value_tree_root::{owner_root_of_facts_on, TaskRunTreeFacts};
use crate::history::reads::{
    TaskAbsenceReason, TaskEndRead, TaskReadOutcome, TaskRunEndRecord, TaskRunLifecycleState,
};
use perennial_core_db::db::retention_class_cache::CachedClass;
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, PooledConnection, WorkDeadline};
use perennial_core_model::core::declarations::RetentionFamily;
use perennial_core_model::core::value_codec::{CodecRoot, ValueCodec};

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

/// The end probe of one class: one row with the end row, the run row and the
/// name. The columns of a row that the class does not hold are null.
///
/// The server locks the tables in the order of the text. The runs leaf comes first, as in
/// the drop of an id range (`TASK_FACT_TABLES`): in another order the read and the drop
/// can each hold the leaf that the other waits for.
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
         FROM (SELECT 1) AS one_row \
         LEFT JOIN perennial.{runs_leaf} t ON t.id = $1 AND t.retention_class_id = $2 \
         LEFT JOIN perennial.{ends_leaf} e ON e.task_run_id = $1 AND e.retention_class_id = $2 \
         LEFT JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
         LEFT JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id"
    )
}

/// A run that the end probe of a class found.
enum ProbedRun {
    /// Its end, or the name of its other definition.
    Answered(CheckedEndRead),
    /// It has the expected definition and no end.
    Open { retention_class_id: i16 },
}

/// What one probe of the end of one class found.
enum ClassProbe {
    /// The class holds the run.
    Found(ProbedRun),
    /// The class holds no row of the run.
    NoRow,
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
    let probed = probe_ends(
        &mut conn,
        &request,
        family,
        known_retention_class_id,
        &mut missing_leaf_classes,
    )
    .await?;
    match probed {
        Some(ProbedRun::Answered(read)) => return Ok(TaskReadOutcome::Found(read)),
        Some(ProbedRun::Open { retention_class_id }) => {
            drop(conn);
            return read_open_run(pool, &request, retention_class_id).await;
        }
        None => {}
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

/// The read of a run that the end probe found open: its live attempt, or the
/// end that came after the probe. The probe checked its definition. Checks out
/// a connection of its own: the caller holds none.
///
/// Errors: as [`read_task_run_detail`].
async fn read_open_run(
    pool: &CorePool,
    request: &EndReadRequest<'_>,
    retention_class_id: i16,
) -> Result<TaskReadOutcome<CheckedEndRead>, TaskReadError> {
    let state_read = read_task_run_detail(
        pool,
        request.log,
        request.task_run_id,
        Some(retention_class_id),
        request.codec,
        request.codec_root_override,
    );
    // Boxed: each wait holds the future of its read, and few runs need this one.
    match Box::pin(state_read).await? {
        TaskReadOutcome::Found(detail) => {
            let read = match detail.state {
                TaskRunLifecycleState::Live(state) => TaskEndRead::Pending {
                    retention_class_id,
                    state,
                },
                TaskRunLifecycleState::Ended(end) => TaskEndRead::Ended(end),
            };
            Ok(TaskReadOutcome::Found(CheckedEndRead::Read(read)))
        }
        TaskReadOutcome::Absent {
            task_run_id,
            reason,
        } => Ok(TaskReadOutcome::Absent {
            task_run_id,
            reason,
        }),
    }
}

/// The first statement: the run in the attempt queue, if it is there.
async fn probe_live(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    known_retention_class_id: Option<i16>,
) -> Result<Option<CheckedEndRead>, BrokerError> {
    let statement = &PROBE_ATTEMPT_QUEUE_BY_ID;
    let rows = read_on(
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
    let name: &str = decode_col(&live_row, statement.name(), "task_name")?;
    Ok(Some(match request.expected.accepts(name) {
        true => CheckedEndRead::Read(TaskEndRead::Pending {
            retention_class_id: live_class_id,
            state: live_facts,
        }),
        false => CheckedEndRead::OfAnotherDefinition {
            found_name: name.to_owned(),
        },
    }))
}

/// The second statement, for each candidate class, until one holds the run.
/// None: no class holds a row of it.
async fn probe_ends(
    conn: &mut PooledConnection,
    request: &EndReadRequest<'_>,
    family: RetentionFamily,
    known_retention_class_id: Option<i16>,
    missing_leaf_classes: &mut HashSet<i16>,
) -> Result<Option<ProbedRun>, TaskReadError> {
    let candidates = candidate_classes(conn, request, family, known_retention_class_id).await?;
    let mut tried: Option<HashSet<i16>> = candidates
        .may_miss_new_classes
        .then(|| HashSet::with_capacity(candidates.classes.len()));
    for (class_id, meta) in candidates.classes {
        if let Some(tried) = &mut tried {
            tried.insert(class_id);
        }
        match probe_class(conn, request, class_id, meta).await? {
            ClassProbe::Found(run) => return Ok(Some(run)),
            ClassProbe::NoRow => {}
            ClassProbe::MissingLeaf => {
                missing_leaf_classes.insert(class_id);
            }
        }
    }
    let Some(mut tried) = tried else {
        return Ok(None);
    };
    for (class_id, class) in load_family_on(conn, request, family).await? {
        if !tried.insert(class_id) {
            continue;
        }
        match probe_class(conn, request, class_id, class.meta).await? {
            ClassProbe::Found(run) => return Ok(Some(run)),
            ClassProbe::NoRow => {}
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
    let rows = read_on(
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
    let ends_leaf = retention_leaf_name("perennial_task_run_ends", task_run_id, class_id, meta)?;
    let runs_leaf = retention_leaf_name("perennial_task_runs", task_run_id, class_id, meta)?;
    let sql = build_task_run_end_probe_sql(&ends_leaf, &runs_leaf);
    let rows = match read_unnamed_on(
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
        return Err(BrokerError::RowDecode(RowDecodeError::NoRow {
            statement: END_PROBE_STATEMENT,
        })
        .into());
    };
    let ended: Option<Uuid> = decode_col(&row, END_PROBE_STATEMENT, "task_run_id")?;
    let name: Option<&str> = decode_col(&row, END_PROBE_STATEMENT, "task_name")?;
    let name = match (name, ended) {
        (Some(name), _) => name,
        (None, None) => return Ok(ClassProbe::NoRow),
        (None, Some(_)) => {
            return Err(ContractBreach::row_missing(ended_run(task_run_id), &runs_leaf).into());
        }
    };
    if !request.expected.accepts(name) {
        let other = CheckedEndRead::OfAnotherDefinition {
            found_name: name.to_owned(),
        };
        return Ok(ClassProbe::Found(ProbedRun::Answered(other)));
    }
    if ended.is_none() {
        return Ok(ClassProbe::Found(ProbedRun::Open {
            retention_class_id: class_id,
        }));
    }
    let facts = tree_facts_of_end_row(&row)?;
    let codec_root = codec_root_of_end_row(conn, request, class_id, meta, facts).await?;
    let mut end = decode_task_run_end_row(&row, request.codec, codec_root)?;
    complete_step_end(conn, request, class_id, meta, facts, codec_root, &mut end).await?;
    let ended = CheckedEndRead::Read(TaskEndRead::Ended(Box::new(end)));
    Ok(ClassProbe::Found(ProbedRun::Answered(ended)))
}

/// The tree facts of the run of the end probe row `row`.
fn tree_facts_of_end_row(
    row: &perennial_core_db::db::Row,
) -> Result<TaskRunTreeFacts, BrokerError> {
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
