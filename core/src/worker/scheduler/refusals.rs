//! The count of the fires that a scheduler tick refused.
//!
//! A refused fire is committed (a refusal row and a feed event) by the fire
//! transaction. This module counts it in the telemetry, under the schedule
//! label carried from `SCAN_DUE_SCHEDULES` (`name` and `owner`), issuing zero
//! extra database queries.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::worker::telemetry::{RefusedSchedule, WorkerTelemetry};
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;

/// One fire that a tick refused, carrying the schedule label already read by
/// `SCAN_DUE_SCHEDULES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RefusedFire {
    pub(crate) schedule: RefusedSchedule,
    pub(crate) cause: ScheduleRefusalCause,
}

/// Counts each fire of `refused` in `telemetry`, under its schedule and its
/// cause, without issuing any database queries.
pub(crate) fn count_refused_fires(telemetry: &WorkerTelemetry, refused: &[RefusedFire]) {
    for fire in refused {
        telemetry.schedule_fire_refused(&fire.schedule, fire.cause);
    }
}
