//! The code schedules of a declaration: the schedules of its schedule set, and
//! the row that names the worker that wrote the set last
//! (`perennial_schedule_sets.registered_by`).
//!
//! A write touches only the set of the declaration: it writes each schedule
//! that the set lists, deletes the definitions that the set lists no more, and
//! keeps the name rows and the state rows. A schedule of another set, and one
//! that data owns, is never written: a declared name that one of them has
//! refuses the whole declaration.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use tokio_postgres::{Row, Transaction};

use super::conflicts::{refuse_schedule_name_of_another_owner, ScheduleOwner};
use super::{
    duration_to_micros, ensure_retention_class, lookup_task_info, lookup_workflow_info,
    next_int_id, DeclarationWriter, RegisteredIds, RegistrationError,
};
use crate::broker::schedules::{
    prepare_schedule_definition, PreparedScheduleDef, ScheduleDeadline, ScheduleError,
    ScheduleTarget,
};
use perennial_core_model::check_words::problem_code::CheckProblemCode;
use perennial_core_model::core::declarations::{
    CodeScheduleDeclaration, CodeSchedules, ScheduleTargetSpec, StoredValueLimitDeclaration,
    TaskKind,
};
use perennial_core_model::core::schedule_times::initial_next_fire_at;
use perennial_core_model::core::value_codec::{ValueCodec, ValueCodecError};

/// Locks the state rows of the code schedules whose definitions a declaration
/// of `code_schedules` writes or deletes: the ones of its set and the ones that
/// it names. Locks nothing without a set.
///
/// Errors: [`RegistrationError::ScheduleNameOwnedByData`] for a declared name
/// that a data schedule has; [`RegistrationError::ScheduleNameOwnedByOtherSet`]
/// for a declared name that a schedule of another set has;
/// [`RegistrationError::Statement`].
pub(super) async fn lock_code_schedules_in_tx(
    tx: &Transaction<'_>,
    code_schedules: &CodeSchedules,
) -> Result<(), RegistrationError> {
    let CodeSchedules::Set(set) = code_schedules else {
        return Ok(());
    };
    // 2. Lock the state rows of the schedules of the set and of any schedule named by this
    //    registration in ascending name order before any write, honoring the transaction lock order.
    let target_schedule_names: Vec<&str> = set.schedules.iter().map(|s| s.name.as_str()).collect();
    let _locked_states = tx
        .query(
            "SELECT s.schedule_name_id, n.name \
             FROM perennial.perennial_schedule_state AS s \
             JOIN perennial.perennial_schedule_names AS n ON n.schedule_name_id = s.schedule_name_id \
             LEFT JOIN perennial.perennial_schedule_definitions AS d ON d.schedule_name_id = s.schedule_name_id \
             WHERE d.schedule_set = $2 OR n.name = ANY($1::text[]) \
             ORDER BY n.name ASC \
             FOR UPDATE OF s",
            &[&target_schedule_names, &set.name],
        )
        .await?;

    // Fail fast if data (owner = 2) or another set owns a declared name.
    let conflict_row = tx
        .query_opt(
            "SELECT n.name, d.owner, d.schedule_set \
             FROM perennial.perennial_schedule_definitions AS d \
             JOIN perennial.perennial_schedule_names AS n ON n.schedule_name_id = d.schedule_name_id \
             WHERE d.schedule_set IS DISTINCT FROM $2 AND n.name = ANY($1::text[]) \
             ORDER BY n.name ASC \
             LIMIT 1",
            &[&target_schedule_names, &set.name],
        )
        .await?;
    match conflict_row {
        Some(row) => refuse_schedule_name_of_another_owner(
            row.get(0),
            &set.name,
            &ScheduleOwner::of_stored(row.get(1), row.get(2))?,
        ),
        None => Ok(()),
    }
}

/// The columns of `perennial_schedule_definitions` that a schedule target
/// writes: a task target sets the task, the priority and the deadline; a
/// workflow target sets the workflow and its declared version.
struct ScheduleTargetColumns {
    target_kind: i16,
    task_name_id: Option<i32>,
    workflow_id: Option<i32>,
    workflow_version: Option<i16>,
    priority: Option<i16>,
    deadline_after_us: Option<i64>,
}

/// What every schedule of one write of a set has in common.
struct SetWrite<'a> {
    set_name: &'a str,
    writer: DeclarationWriter,
    codec: Option<&'a dyn ValueCodec>,
    /// The limit of the definitions that hold the set, for the stored form of each input.
    stored_value_limit: StoredValueLimitDeclaration,
    /// The database time after the lock waits of the transaction: no first fire
    /// time is from before their end.
    now: DateTime<Utc>,
}

/// Step 15 of a registration: writes the schedules of the set of
/// `code_schedules`, deletes the definitions of the set that it lists no more,
/// and makes the worker of `ids` the registrant of the set. Writes nothing
/// without a set. The rows of the targets are written. Does not commit. An input gets its
/// stored form from the codec, under the stored value limit of the same definitions.
///
/// Errors: [`RegistrationError`]; the caller rolls back.
pub(super) async fn write_code_schedules_in_tx(
    tx: &Transaction<'_>,
    code_schedules: &CodeSchedules,
    writer: DeclarationWriter,
    (codec, stored_value_limit): (Option<&dyn ValueCodec>, StoredValueLimitDeclaration),
    ids: &mut RegisteredIds,
) -> Result<(), RegistrationError> {
    let CodeSchedules::Set(set) = code_schedules else {
        return Ok(());
    };
    let mut listed_schedule_ids: Vec<i32> = Vec::with_capacity(set.schedules.len());
    if !set.schedules.is_empty() {
        let write = SetWrite {
            set_name: &set.name,
            writer,
            codec,
            stored_value_limit,
            now: tx
                .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
                .await?
                .get(0),
        };
        for schedule in &set.schedules {
            let schedule_name_id = write_code_schedule_in_tx(tx, schedule, &write, ids).await?;
            listed_schedule_ids.push(schedule_name_id);
        }
    }
    tx.execute(
        "DELETE FROM perennial.perennial_schedule_definitions AS d \
         WHERE d.schedule_set = $2 \
           AND d.schedule_name_id <> ALL($1::int4[])",
        &[&listed_schedule_ids, &set.name],
    )
    .await?;
    tx.execute(
        "INSERT INTO perennial.perennial_schedule_sets (registered_by, name) VALUES ($1, $2) \
         ON CONFLICT (name) DO UPDATE SET registered_by = EXCLUDED.registered_by",
        &[&ids.worker_id, &set.name],
    )
    .await?;
    Ok(())
}

/// Writes the name row, the definition and the state row of one schedule, and
/// gives its name id.
async fn write_code_schedule_in_tx(
    tx: &Transaction<'_>,
    schedule: &CodeScheduleDeclaration,
    write: &SetWrite<'_>,
    ids: &mut RegisteredIds,
) -> Result<i32, RegistrationError> {
    let retention_class_id =
        ensure_retention_class(tx, schedule.retention_class(), &mut ids.retention_classes).await?;
    let schedule_name_id = ensure_schedule_name(tx, &schedule.name).await?;
    let stored_definition = tx
        .query_opt(
            "SELECT owner, schedule_set FROM perennial.perennial_schedule_definitions \
             WHERE schedule_name_id = $1",
            &[&schedule_name_id],
        )
        .await?;
    if let Some(owner_row) = &stored_definition {
        let owner = ScheduleOwner::of_stored(owner_row.get(0), owner_row.get(1))?;
        refuse_schedule_name_of_another_owner(&schedule.name, write.set_name, &owner)?;
    }
    let target = resolve_schedule_target(tx, schedule).await?;
    let prepared = prepare_schedule_definition(
        &schedule.name,
        &schedule.pattern,
        &schedule.time_zone,
        &target.target,
        &schedule.input,
        retention_class_id,
        schedule.catch_up,
        write.codec,
    )
    .map_err(|refusal| refused_definition(&schedule.name, &refusal))?;
    refuse_input_over_limit(&prepared, write.stored_value_limit)?;
    let next_fire_at = first_fire_time(schedule, &prepared, write.now)?;
    write_schedule_definition_in_tx(tx, schedule_name_id, &target.columns, &prepared, write)
        .await?;
    write_schedule_state_in_tx(
        tx,
        schedule_name_id,
        next_fire_at,
        &prepared.config_hash,
        ScheduleReturn::of(write.writer, stored_definition.as_ref()),
    )
    .await?;
    let _none = ids
        .schedule_names
        .insert(schedule.name.clone(), schedule_name_id);
    Ok(schedule_name_id)
}

/// The refusal of the definition of the code schedule `name`. An input above the largest
/// storable value is over every limit. Pure.
fn refused_definition(name: &str, refusal: &ScheduleError) -> RegistrationError {
    if let ScheduleError::Codec(ValueCodecError::StoredSizeExceeded { actual, limit, .. }) = refusal
    {
        return RegistrationError::ScheduleInputOverLimit {
            name: name.to_owned(),
            actual_bytes: *actual,
            limit_bytes: *limit,
        };
    }
    RegistrationError::InvalidDeclaration(format!("schedule `{name}`: {refusal}"))
}

/// Refuses a schedule whose stored input is above `limit`: each of its fires would be
/// refused. Pure.
///
/// Errors: [`RegistrationError::ScheduleInputOverLimit`].
fn refuse_input_over_limit(
    prepared: &PreparedScheduleDef,
    limit: StoredValueLimitDeclaration,
) -> Result<(), RegistrationError> {
    let actual_bytes = prepared.encoded_input.len();
    // The registration checked the bound of the limit before it wrote a row.
    let limit_bytes = usize::try_from(limit.bytes()).map_err(|_| {
        RegistrationError::InvalidDeclaration(format!("the stored value limit is {limit}"))
    })?;
    match actual_bytes > limit_bytes {
        true => Err(RegistrationError::ScheduleInputOverLimit {
            name: prepared.name.clone(),
            actual_bytes,
            limit_bytes,
        }),
        false => Ok(()),
    }
}

async fn ensure_schedule_name(tx: &Transaction<'_>, name: &str) -> Result<i32, RegistrationError> {
    let existing = tx
        .query_opt(
            "SELECT schedule_name_id FROM perennial.perennial_schedule_names WHERE name = $1",
            &[&name],
        )
        .await?;
    if let Some(row) = existing {
        return Ok(row.get(0));
    }
    let new_id = next_int_id(tx, "perennial_schedule_names", "schedule_name_id").await?;
    tx.execute(
        "INSERT INTO perennial.perennial_schedule_names (schedule_name_id, name) VALUES ($1, $2)",
        &[&new_id, &name],
    )
    .await?;
    Ok(new_id)
}

/// The target of a code schedule, with the ids of its registry rows.
struct ResolvedTarget {
    columns: ScheduleTargetColumns,
    target: ScheduleTarget,
}

/// Reads the registry row of the target of `schedule`.
///
/// Errors: [`RegistrationError::RefusedByCheckRule`] for a task that is not
/// queued; [`RegistrationError::InvalidDeclaration`] for a target that is not
/// registered and for a deadline that no row can hold.
async fn resolve_schedule_target(
    tx: &Transaction<'_>,
    schedule: &CodeScheduleDeclaration,
) -> Result<ResolvedTarget, RegistrationError> {
    match &schedule.target {
        ScheduleTargetSpec::Task {
            task_name,
            priority,
            deadline_after,
            ..
        } => {
            let (task_name_id, kind) = lookup_task_info(tx, task_name).await?;
            if kind != TaskKind::Queued {
                return Err(RegistrationError::RefusedByCheckRule {
                    rule: CheckProblemCode::ScheduleTargetNotQueuedTask,
                    detail: format!(
                        "schedule `{}` task target `{task_name}` must be a queued task",
                        schedule.name
                    ),
                });
            }
            let deadline_after_us = deadline_after
                .map(|deadline| duration_to_micros("schedule start_within", deadline))
                .transpose()?;
            Ok(ResolvedTarget {
                columns: ScheduleTargetColumns {
                    target_kind: 1,
                    task_name_id: Some(task_name_id),
                    workflow_id: None,
                    workflow_version: None,
                    priority: *priority,
                    deadline_after_us,
                },
                target: declared_target(schedule)?,
            })
        }
        ScheduleTargetSpec::Workflow {
            workflow_name,
            version,
            ..
        } => {
            let (workflow_id, _form) = lookup_workflow_info(tx, workflow_name).await?;
            Ok(ResolvedTarget {
                columns: ScheduleTargetColumns {
                    target_kind: 2,
                    task_name_id: None,
                    workflow_id: Some(workflow_id),
                    workflow_version: Some(*version),
                    priority: None,
                    deadline_after_us: None,
                },
                target: declared_target(schedule)?,
            })
        }
    }
}

/// The target that `schedule` declares, as the rules of a definition read it.
/// Pure.
///
/// Errors: [`RegistrationError::InvalidDeclaration`] for a deadline that no row
/// can hold.
pub fn declared_target(
    schedule: &CodeScheduleDeclaration,
) -> Result<ScheduleTarget, RegistrationError> {
    match &schedule.target {
        ScheduleTargetSpec::Task {
            task_name,
            priority,
            deadline_after,
            ..
        } => Ok(ScheduleTarget::Task {
            task_name: task_name.clone(),
            priority: *priority,
            deadline_after: deadline_after
                .map(ScheduleDeadline::new)
                .transpose()
                .map_err(|err| {
                    RegistrationError::InvalidDeclaration(format!(
                        "schedule `{}` invalid start_within: {err}",
                        schedule.name
                    ))
                })?,
        }),
        ScheduleTargetSpec::Workflow {
            workflow_name,
            version,
            ..
        } => Ok(ScheduleTarget::Workflow {
            workflow_name: workflow_name.clone(),
            version: *version,
        }),
    }
}

/// The first fire time of `schedule` after `now`. Pure.
///
/// Errors: [`RegistrationError::InvalidDeclaration`].
fn first_fire_time(
    schedule: &CodeScheduleDeclaration,
    prepared: &PreparedScheduleDef,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, RegistrationError> {
    initial_next_fire_at(&prepared.pattern, now, &prepared.timezone)
        .map_err(|err| {
            RegistrationError::InvalidDeclaration(format!(
                "schedule `{}` invalid time_zone `{}`: {err}",
                schedule.name, schedule.time_zone
            ))
        })?
        .ok_or_else(|| {
            RegistrationError::InvalidDeclaration(format!(
                "schedule `{}` has no computable next fire time",
                schedule.name
            ))
        })
}

async fn write_schedule_definition_in_tx(
    tx: &Transaction<'_>,
    schedule_name_id: i32,
    target: &ScheduleTargetColumns,
    prepared: &PreparedScheduleDef,
    write: &SetWrite<'_>,
) -> Result<(), RegistrationError> {
    tx.execute(
        "INSERT INTO perennial.perennial_schedule_definitions ( \
             schedule_name_id, command_id, request_digest, created_at, deadline_after, \
             task_name_id, workflow_id, workflow_version, catch_up, priority, \
             retention_class_id, owner, target_kind, input, pattern, time_zone, schedule_set \
         ) VALUES ( \
             $1, NULL, $2, perennial.perennial_now(), \
             CASE WHEN $3::bigint IS NULL THEN NULL \
                  ELSE ($3::bigint::text || ' microseconds')::interval \
             END, \
             $4, $5, $6, $7, $8, $9, \
             1, $10, $11, $12, $13, $14 \
         ) \
         ON CONFLICT (schedule_name_id) DO UPDATE SET \
             request_digest = EXCLUDED.request_digest, \
             deadline_after = EXCLUDED.deadline_after, \
             task_name_id = EXCLUDED.task_name_id, \
             workflow_id = EXCLUDED.workflow_id, \
             workflow_version = EXCLUDED.workflow_version, \
             catch_up = EXCLUDED.catch_up, \
             priority = EXCLUDED.priority, \
             retention_class_id = EXCLUDED.retention_class_id, \
             target_kind = EXCLUDED.target_kind, \
             input = EXCLUDED.input, \
             pattern = EXCLUDED.pattern, \
             time_zone = EXCLUDED.time_zone \
         WHERE perennial_schedule_definitions.schedule_set = EXCLUDED.schedule_set",
        &[
            &schedule_name_id,
            &prepared.request_digest,
            &target.deadline_after_us,
            &target.task_name_id,
            &target.workflow_id,
            &target.workflow_version,
            &prepared.catch_up,
            &target.priority,
            &prepared.retention_class_id,
            &target.target_kind,
            &prepared.encoded_input,
            &prepared.pattern_text,
            &prepared.timezone,
            &write.set_name,
        ],
    )
    .await?;
    Ok(())
}

/// How a written schedule stands to its state row, when it has one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScheduleReturn {
    /// A starting worker brings the schedule back: it fires from now on.
    FiresFromNowOn,
    /// The schedule keeps its next fire time, unless its pattern or its time
    /// zone changed.
    KeepsItsNextFireTime,
}

impl ScheduleReturn {
    /// Pure. `stored_definition` is the definition before the write.
    fn of(writer: DeclarationWriter, stored_definition: Option<&Row>) -> Self {
        match (writer, stored_definition) {
            (DeclarationWriter::StartingWorker, None) => Self::FiresFromNowOn,
            (DeclarationWriter::StartingWorker, Some(_))
            | (DeclarationWriter::LiveWorker, None | Some(_)) => Self::KeepsItsNextFireTime,
        }
    }
}

async fn write_schedule_state_in_tx(
    tx: &Transaction<'_>,
    schedule_name_id: i32,
    next_fire_at: DateTime<Utc>,
    config_hash: &[u8],
    schedule_return: ScheduleReturn,
) -> Result<(), RegistrationError> {
    let existing_state = tx
        .query_opt(
            "SELECT config_hash FROM perennial.perennial_schedule_state WHERE schedule_name_id = $1",
            &[&schedule_name_id],
        )
        .await?;
    let Some(row) = existing_state else {
        tx.execute(
            "INSERT INTO perennial.perennial_schedule_state ( \
                 schedule_name_id, next_fire_at, last_fire_at, resumed_at, paused_at, \
                 last_fire_subject_id, pause_command_id, fire_count, skipped_since_fire, \
                 firing_state, config_hash, updated_at, fire_deferred \
             ) VALUES ( \
                 $1, $2, NULL, NULL, NULL, \
                 NULL, NULL, 0, 0, \
                 1, $3, perennial.perennial_now(), false \
             )",
            &[&schedule_name_id, &next_fire_at, &config_hash],
        )
        .await?;
        return Ok(());
    };
    let stored_hash: Vec<u8> = row.get(0);
    if schedule_return == ScheduleReturn::FiresFromNowOn || stored_hash.as_slice() != config_hash {
        tx.execute(
            "UPDATE perennial.perennial_schedule_state \
             SET next_fire_at = $2, config_hash = $3, updated_at = perennial.perennial_now(), \
                 fire_deferred = false \
             WHERE schedule_name_id = $1",
            &[&schedule_name_id, &next_fire_at, &config_hash],
        )
        .await?;
    }
    Ok(())
}

/// Writes `schedules` as the set `test-set` of the registered worker `worker_id`,
/// as its start writes them, with a connection of its own. Gives the schedule
/// name ids by name.
#[cfg(any(test, feature = "test-support"))]
pub async fn declare_code_schedules(
    url: &str,
    worker_id: i32,
    schedules: Vec<CodeScheduleDeclaration>,
) -> Result<std::collections::HashMap<String, i32>, RegistrationError> {
    let mut client = crate::test_support::connect(url).await;
    let tx = client.transaction().await?;
    super::lock_registry_in_tx(&tx).await?;
    let code_schedules = CodeSchedules::test_set(schedules);
    lock_code_schedules_in_tx(&tx, &code_schedules).await?;
    let mut ids = RegisteredIds::of_worker(worker_id);
    let writer = DeclarationWriter::StartingWorker;
    let limit = StoredValueLimitDeclaration::LargestStorable;
    write_code_schedules_in_tx(&tx, &code_schedules, writer, (None, limit), &mut ids).await?;
    tx.commit().await?;
    Ok(ids.schedule_names)
}
