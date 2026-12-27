//! The count of the fires that a scheduler tick refused.
//!
//! A refused fire is committed (a refusal row and a feed event) by the fire
//! transaction. This module only counts it in the telemetry, under the name
//! of its schedule and its cause. The fire transaction names the schedule by
//! its id, so the name is read once per schedule of the tick, however many of
//! its fires the tick refused: a catch-up after a long stop can refuse each
//! fire time of each schedule.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::hash_map::{Entry, HashMap};

use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::schedules::ScheduleRefusalCause;
use crate::db::{CorePool, ParameterType, TypedStatement};
use crate::telemetry::worker::{RefusedSchedule, WorkerTelemetry};

/// One fire that a tick refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RefusedFire {
    pub(crate) schedule_name_id: i32,
    pub(crate) cause: ScheduleRefusalCause,
}

static READ_SCHEDULE_NAME: TypedStatement = TypedStatement::new(
    "scheduler_read_refused_schedule_name",
    "SELECT n.name, d.owner FROM perennial.perennial_schedule_names n \
     LEFT JOIN perennial.perennial_schedule_definitions d USING (schedule_name_id) \
     WHERE n.schedule_name_id = $1",
    &[ParameterType::Int4],
);

/// The owner of a schedule definition (`perennial_schedule_definitions.owner`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScheduleOwner {
    Code,
    Data,
}

impl ScheduleOwner {
    fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Code),
            2 => Some(Self::Data),
            _ => None,
        }
    }
}

/// The schedule `schedule_name_id`, or `None` when no such schedule name
/// exists.
///
/// Errors: [`BrokerError`] when the read fails, or when the stored owner is
/// no owner. A read has no effect.
async fn read_schedule(
    pool: &CorePool,
    log: StatementLog,
    schedule_name_id: i32,
) -> Result<Option<RefusedSchedule>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &READ_SCHEDULE_NAME, deadline).await?;
    let rows = query_on(
        &mut connection,
        log,
        &READ_SCHEDULE_NAME.bind().value(&schedule_name_id).finish(),
        deadline,
    )
    .await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let name: String = column(row, &READ_SCHEDULE_NAME, "name")?;
    let owner: Option<i16> = column(row, &READ_SCHEDULE_NAME, "owner")?;
    let schedule = match owner.map(ScheduleOwner::from_db_code) {
        None => RefusedSchedule::Removed { name },
        Some(Some(ScheduleOwner::Code)) => RefusedSchedule::OwnedByCode { name },
        Some(Some(ScheduleOwner::Data)) => RefusedSchedule::OwnedByData,
        Some(None) => {
            return Err(BrokerError::from(RowDecodeError::Shape {
                statement: READ_SCHEDULE_NAME.name(),
                reason: format!("the schedule {schedule_name_id} has an owner code of no owner"),
            }))
        }
    };
    Ok(Some(schedule))
}

/// The schedule `schedule_name_id` as the label of its refused fires. A
/// schedule that cannot be read is [`RefusedSchedule::NotRead`], and the
/// failure is logged: the count is never lost for a failed read.
async fn labelled_schedule(
    pool: &CorePool,
    log: StatementLog,
    schedule_name_id: i32,
) -> RefusedSchedule {
    match read_schedule(pool, log, schedule_name_id).await {
        Ok(Some(schedule)) => schedule,
        Ok(None) => RefusedSchedule::NotRead,
        Err(error) => {
            tracing::warn!(
                schedule_name_id,
                %error,
                "the schedule of a refused fire was not read ({error}); its refusals count \
                 under the fallback schedule value"
            );
            RefusedSchedule::NotRead
        }
    }
}

/// Counts each fire of `refused` in `telemetry`, under its schedule and its
/// cause. Reads each schedule once.
pub(crate) async fn count_refused_fires(
    pool: &CorePool,
    log: StatementLog,
    telemetry: &WorkerTelemetry,
    refused: &[RefusedFire],
) {
    let mut schedules: HashMap<i32, RefusedSchedule> = HashMap::new();
    for fire in refused {
        let schedule = match schedules.entry(fire.schedule_name_id) {
            Entry::Occupied(read) => read.into_mut(),
            Entry::Vacant(unread) => {
                unread.insert(labelled_schedule(pool, log, fire.schedule_name_id).await)
            }
        };
        telemetry.schedule_fire_refused(schedule, fire.cause);
    }
}
