//! The check of the live check that compares the schedule set of this build
//! with the one that a live worker registered. The registry keeps one list for
//! each set, the list of the worker that wrote it last, so two live workers of
//! one set with different lists show as a difference between the stored list
//! and the list of one of their builds.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use uuid::Uuid;

use super::LiveFinding;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::core::declarations::{
    CodeScheduleDeclaration, CodeSchedules, ScheduleSetDeclaration, ScheduleTargetSpec,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::registries::code_schedules::declared_target;
use perennial_core_store::broker::schedules::prepare_schedule_definition;

/// The stored schedules of the set `$1` when its registrant is live. No row
/// when no live worker is the registrant; one row with a null `schedule` for a
/// set with no schedule. No bound of its own: a set holds the schedules of one
/// declaration.
static REGISTERED_SET: TypedStatement = TypedStatement::new(
    "check_live_registered_schedule_set",
    "SELECT c.registered_by, d.name AS schedule, d.request_digest, d.workflow_version, \
            d.catch_up, d.pattern, d.time_zone, d.retention_class_id, d.retention_family, \
            d.retention_kind, d.period_days \
     FROM perennial.perennial_schedule_sets c \
     JOIN perennial.perennial_workers w \
       ON w.worker_id = c.registered_by AND w.dead_at IS NULL AND w.stopped_at IS NULL \
     LEFT JOIN ( \
         SELECT s.schedule_set, n.name, s.request_digest, s.workflow_version, s.catch_up, \
                s.pattern, s.time_zone, s.retention_class_id, r.family AS retention_family, \
                r.kind AS retention_kind, r.period_days \
         FROM perennial.perennial_schedule_definitions s \
         JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = s.schedule_name_id \
         JOIN perennial.perennial_retention_classes r ON r.retention_class_id = s.retention_class_id \
     ) d ON d.schedule_set = c.name \
     WHERE c.name = $1 ORDER BY d.name",
    &[ParameterType::Text],
);

/// How the schedules of a set that a live worker registered differ from the
/// ones that this build declares. At least one list has a name; each list is in
/// name order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleSetDifferences {
    /// The schedules that only the live worker lists.
    pub only_registered: Vec<String>,
    /// The schedules that only this build lists.
    pub only_declared: Vec<String>,
    /// The schedules that both list with another target, input, pattern, time
    /// zone, catch-up, deadline, priority or retention.
    pub other_definition: Vec<String>,
}

/// The stored definition of one schedule of a set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RegisteredSchedule {
    /// The digest of the target, the plain input, the priority, the deadline
    /// and the retention class.
    pub request_digest: Uuid,
    /// The version of a workflow target; none for a task target.
    pub workflow_version: Option<i16>,
    pub catch_up: i32,
    pub pattern_text: String,
    pub time_zone: String,
    pub retention_class_id: i16,
    /// The family code, the kind code and the period of the retention class.
    pub retention: (i16, i16, Option<i16>),
}

/// The set that a live worker registered: its schedules by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RegisteredSet {
    pub registered_by: i32,
    pub schedules: BTreeMap<String, RegisteredSchedule>,
}

fn registered_schedule(row: &Row) -> Result<RegisteredSchedule, RowDecodeError> {
    let statement = &REGISTERED_SET;
    Ok(RegisteredSchedule {
        request_digest: column(row, statement, "request_digest")?,
        workflow_version: column(row, statement, "workflow_version")?,
        catch_up: column(row, statement, "catch_up")?,
        pattern_text: column(row, statement, "pattern")?,
        time_zone: column(row, statement, "time_zone")?,
        retention_class_id: column(row, statement, "retention_class_id")?,
        retention: (
            column(row, statement, "retention_family")?,
            column(row, statement, "retention_kind")?,
            column(row, statement, "period_days")?,
        ),
    })
}

/// The set that `rows` of [`REGISTERED_SET`] hold; none when no live worker is
/// its registrant.
fn registered_set(rows: &[Row]) -> Result<Option<RegisteredSet>, RowDecodeError> {
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let mut schedules = BTreeMap::new();
    for row in rows {
        let name: Option<String> = column(row, &REGISTERED_SET, "schedule")?;
        if let Some(name) = name {
            let _none = schedules.insert(name, registered_schedule(row)?);
        }
    }
    Ok(Some(RegisteredSet {
        registered_by: column(first, &REGISTERED_SET, "registered_by")?,
        schedules,
    }))
}

/// The version of a workflow target; none for a task target, which has no
/// version. Pure.
const fn declared_workflow_version(target: &ScheduleTargetSpec) -> Option<i16> {
    match target {
        ScheduleTargetSpec::Task { .. } => None,
        ScheduleTargetSpec::Workflow { version, .. } => Some(*version),
    }
}

/// Whether a registration of `declared` writes the definition `registered`.
/// Pure.
///
/// Errors: [`ContractBreach`] for a declaration that no registration can write.
fn is_same_definition(
    registered: &RegisteredSchedule,
    declared: &CodeScheduleDeclaration,
) -> Result<bool, ContractBreach> {
    let class = declared.retention_class();
    let retention = (
        class.family.as_i16(),
        class.kind.code(),
        class.kind.period_days(),
    );
    if registered.retention != retention {
        return Ok(false);
    }
    let refused = |cause: String| {
        ContractBreach::does_not_encode(format_args!("the schedule {:?}", declared.name), cause)
    };
    let target = declared_target(declared).map_err(|error| refused(error.to_string()))?;
    // The digest is over the plain input, so the codec of the app is not needed.
    let codec = None;
    let prepared = prepare_schedule_definition(
        &declared.name,
        &declared.pattern,
        &declared.time_zone,
        &target,
        &declared.input,
        registered.retention_class_id,
        declared.catch_up,
        codec,
    )
    .map_err(|error| refused(error.to_string()))?;
    Ok(registered.request_digest == prepared.request_digest
        && registered.workflow_version == declared_workflow_version(&declared.target)
        && registered.catch_up == prepared.catch_up
        && registered.pattern_text == prepared.pattern_text
        && registered.time_zone == prepared.timezone)
}

/// The finding that the registered set gives against the declared one; none
/// when both hold the same schedules. Pure.
///
/// Errors: [`ContractBreach`] for a declaration that no registration can write.
pub(super) fn schedule_set_disagreement(
    registered: &RegisteredSet,
    declared: &ScheduleSetDeclaration,
) -> Result<Option<LiveFinding>, ContractBreach> {
    let mut only_declared = BTreeSet::new();
    let mut other_definition = BTreeSet::new();
    let mut listed = BTreeSet::new();
    for schedule in &declared.schedules {
        let _first = listed.insert(schedule.name.as_str());
        match registered.schedules.get(&schedule.name) {
            None => {
                let _first = only_declared.insert(schedule.name.clone());
            }
            Some(stored) if !is_same_definition(stored, schedule)? => {
                let _first = other_definition.insert(schedule.name.clone());
            }
            Some(_) => {}
        }
    }
    let only_registered: Vec<String> = registered
        .schedules
        .keys()
        .filter(|name| !listed.contains(name.as_str()))
        .cloned()
        .collect();
    if only_registered.is_empty() && only_declared.is_empty() && other_definition.is_empty() {
        return Ok(None);
    }
    Ok(Some(LiveFinding::WorkersDisagreeOnSchedules {
        schedule_set: declared.name.clone(),
        differences: ScheduleSetDifferences {
            only_registered,
            only_declared: only_declared.into_iter().collect(),
            other_definition: other_definition.into_iter().collect(),
        },
        registered_by: registered.registered_by,
    }))
}

/// The finding of the schedule set of this build: a live worker registered
/// other schedules of it. None when this build declares no set. Reads only.
pub(super) async fn schedule_set_finding(
    pool: &CorePool,
    log: StatementLog,
    code_schedules: &CodeSchedules,
) -> Result<Option<LiveFinding>, BrokerError> {
    let CodeSchedules::Set(declared) = code_schedules else {
        return Ok(None);
    };
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &REGISTERED_SET, deadline).await?;
    let read = REGISTERED_SET.bind().value(&declared.name).finish();
    let rows = read_on(&mut conn, log, &read, deadline).await?;
    match registered_set(&rows)? {
        Some(registered) => Ok(schedule_set_disagreement(&registered, declared)?),
        None => Ok(None),
    }
}
