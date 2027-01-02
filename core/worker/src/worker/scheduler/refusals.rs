//! The count of the fire times that a scheduler tick did not fire.
//!
//! A refused fire is committed (a refusal row and a feed event) by the fire
//! transaction, and a deferred one leaves its schedule due. This module counts both in
//! the telemetry, under the schedule label carried from `SCAN_DUE_SCHEDULES` (`name` and
//! `owner`), issuing zero extra database queries.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::worker::telemetry::{RefusedSchedule, WorkerTelemetry};
use perennial_core_model::core::fire_deferral::FireDeferralCause;
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;

/// One fire time that a tick did not fire, carrying the schedule label already read
/// by `SCAN_DUE_SCHEDULES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NotFired {
    pub schedule: RefusedSchedule,
    pub cause: NotFiredCause,
}

/// Why a tick did not fire a due fire time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotFiredCause {
    /// The fire time is refused for good, and the schedule goes on.
    Refused(ScheduleRefusalCause),
    /// The fire time waits for a later tick.
    Deferred(FireDeferralCause),
}

/// Counts each fire time of `not_fired` in `telemetry`, under its schedule and its
/// cause, without issuing any database queries.
pub(crate) fn count_not_fired(telemetry: &WorkerTelemetry, not_fired: &[NotFired]) {
    for fire in not_fired {
        match fire.cause {
            NotFiredCause::Refused(cause) => telemetry.schedule_fire_refused(&fire.schedule, cause),
            NotFiredCause::Deferred(cause) => {
                telemetry.schedule_fire_deferred(&fire.schedule, cause);
            }
        }
    }
}
