//! The count of the fires that a scheduler tick refused.
//!
//! A refused fire is committed (a refusal row and a feed event) by the fire
//! transaction. This module only counts it in the telemetry, under the name
//! of its schedule and its cause. The fire transaction names the schedule by
//! its id, so the name is read once per refused fire; a refusal is an
//! exception, not a path of every tick.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::{checkout_batch, column, query_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::schedules::ScheduleRefusalCause;
use crate::db::{CorePool, ParameterType, TypedStatement};
use crate::telemetry::worker::WorkerTelemetry;

/// The name that stands for a schedule whose name was not read: no declared
/// schedule has it, so the `schedule` label takes its fallback value.
pub(crate) const SCHEDULE_NAME_NOT_READ: &str = "";

/// One fire that a tick refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RefusedFire {
    pub(crate) schedule_name_id: i32,
    pub(crate) cause: ScheduleRefusalCause,
}

static READ_SCHEDULE_NAME: TypedStatement = TypedStatement::new(
    "scheduler_read_refused_schedule_name",
    "SELECT name FROM horsies.horsies_schedule_names WHERE schedule_name_id = $1",
    &[ParameterType::Int4],
);

/// The name of the schedule `schedule_name_id`, or `None` when no such
/// schedule exists (it was removed after the refusal).
///
/// Errors: [`BrokerError`] when the read fails. A read has no effect.
async fn read_schedule_name(
    pool: &CorePool,
    log: StatementLog,
    schedule_name_id: i32,
) -> Result<Option<String>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &READ_SCHEDULE_NAME, deadline).await?;
    let rows = query_on(
        &mut connection,
        log,
        &READ_SCHEDULE_NAME.bind().value(&schedule_name_id).finish(),
        deadline,
    )
    .await?;
    match rows.first() {
        Some(row) => Ok(Some(column(row, &READ_SCHEDULE_NAME, "name")?)),
        None => Ok(None),
    }
}

/// Counts each fire of `refused` in `telemetry`, under its schedule name and
/// its cause. A name that cannot be read counts under
/// [`SCHEDULE_NAME_NOT_READ`], and the failure is logged: the count is
/// never lost for a failed name read.
pub(crate) async fn count_refused_fires(
    pool: &CorePool,
    log: StatementLog,
    telemetry: &WorkerTelemetry,
    refused: &[RefusedFire],
) {
    for fire in refused {
        let name = match read_schedule_name(pool, log, fire.schedule_name_id).await {
            Ok(Some(name)) => name,
            Ok(None) => SCHEDULE_NAME_NOT_READ.to_owned(),
            Err(error) => {
                tracing::warn!(
                    schedule_name_id = fire.schedule_name_id,
                    %error,
                    "the name of a schedule with a refused fire was not read ({error}); the \
                     refusal counts under no schedule name"
                );
                SCHEDULE_NAME_NOT_READ.to_owned()
            }
        };
        telemetry.schedule_fire_refused(&name, fire.cause);
    }
}
