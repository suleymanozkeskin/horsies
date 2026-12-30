//! Due-schedule scan over `perennial_schedule_state` for the 0.9.0 scheduler.
//!
//! Uses `perennial_schedule_state_due (next_fire_at, schedule_name_id)` in keyset
//! order with `perennial_now()`. Only active (`firing_state = 1`) rows are
//! surfaced. A paused schedule (`firing_state = 2`) keeps its `next_fire_at`:
//! the fire times that pass during the pause wait for the resume, where
//! `catch_up` decides which of them fire. A row with no definition (a code
//! schedule that the registry does not list) keeps its `next_fire_at` too. The
//! scan reads past the rows of both kinds that are due, so it reads as many index
//! entries as such rows have a fire time in the past.

use chrono::{DateTime, Utc};

use crate::worker::telemetry::RefusedSchedule;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, TypedStatement};
use perennial_core_store::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::schedules::{ScheduleFiringState, ScheduleOwner};

/// Default number of due schedules fetched per keyset scan page.
pub const DEFAULT_DUE_SCAN_BATCH: usize = 100;

/// Maximum number of due schedules fetched per keyset scan page.
pub const MAX_DUE_SCAN_BATCH: usize = 1_000;

static SCAN_DUE_SCHEDULES: TypedStatement = TypedStatement::new(
    "scheduler_scan_due_schedules",
    "SELECT s.schedule_name_id, n.name, d.owner, s.next_fire_at, s.firing_state \
     FROM perennial.perennial_schedule_state s \
     JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = s.schedule_name_id \
     JOIN perennial.perennial_schedule_definitions d ON d.schedule_name_id = s.schedule_name_id \
     WHERE s.next_fire_at <= perennial.perennial_now() \
       AND s.firing_state = 1 \
       AND ($1::timestamptz IS NULL OR (s.next_fire_at, s.schedule_name_id) > ($1, $2)) \
     ORDER BY s.next_fire_at ASC, s.schedule_name_id ASC \
     LIMIT $3",
    &[
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

/// The owner that the definition of a due schedule stores. Only the label of a
/// refused fire reads it, so a code of no owner stops no fire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DueScheduleOwner {
    Known(ScheduleOwner),
    /// The stored code names no owner: the row is corrupt.
    UnknownCode {
        code: i16,
    },
}

impl DueScheduleOwner {
    /// The owner of the stored code `code`. Pure.
    fn of_stored_code(code: i16) -> Self {
        match ScheduleOwner::from_db_code(code) {
            Some(owner) => Self::Known(owner),
            None => Self::UnknownCode { code },
        }
    }
}

/// Keyset cursor for [`read_due_schedules`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DueScheduleCursor {
    pub next_fire_at: DateTime<Utc>,
    pub schedule_name_id: i32,
}

/// One due schedule row returned by [`read_due_schedules`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueScheduleEntry {
    pub schedule_name_id: i32,
    /// The name of the schedule, for the log lines and refused-fire telemetry.
    pub name: String,
    /// The owner of the schedule definition (`perennial_schedule_definitions.owner`).
    pub owner: DueScheduleOwner,
    pub next_fire_at: DateTime<Utc>,
    pub firing_state: ScheduleFiringState,
}

impl DueScheduleEntry {
    pub const fn cursor(&self) -> DueScheduleCursor {
        DueScheduleCursor {
            next_fire_at: self.next_fire_at,
            schedule_name_id: self.schedule_name_id,
        }
    }

    /// Telemetry label for refused fires of this schedule, reusing the name
    /// and owner already joined by `SCAN_DUE_SCHEDULES` with 0 extra queries.
    /// A schedule of an unknown owner counts under the fallback value: its name
    /// can be user data. Pure.
    pub(crate) fn refused_schedule(&self) -> RefusedSchedule {
        match self.owner {
            DueScheduleOwner::Known(ScheduleOwner::Code) => RefusedSchedule::OwnedByCode {
                name: self.name.clone(),
            },
            DueScheduleOwner::Known(ScheduleOwner::Data) => RefusedSchedule::OwnedByData,
            DueScheduleOwner::UnknownCode { .. } => RefusedSchedule::NotRead,
        }
    }
}

/// Read up to `limit` (clamped to `1..=MAX_DUE_SCAN_BATCH`) due schedules from
/// `perennial_schedule_state` ordered by `(next_fire_at ASC, schedule_name_id ASC)`.
pub(crate) async fn read_due_schedules(
    pool: &CorePool,
    log: StatementLog,
    after: Option<DueScheduleCursor>,
    limit: usize,
) -> Result<Vec<DueScheduleEntry>, BrokerError> {
    let clamped_limit = limit.clamp(1, MAX_DUE_SCAN_BATCH) as i64;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &SCAN_DUE_SCHEDULES, deadline).await?;

    let after_at = after.map(|c| c.next_fire_at);
    let after_id = after.map(|c| c.schedule_name_id);

    let rows = read_on(
        &mut conn,
        log,
        &SCAN_DUE_SCHEDULES
            .bind()
            .value(&after_at)
            .value(&after_id)
            .value(&clamped_limit)
            .finish(),
        deadline,
    )
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let schedule_name_id: i32 = column(row, &SCAN_DUE_SCHEDULES, "schedule_name_id")?;
        let name: String = column(row, &SCAN_DUE_SCHEDULES, "name")?;
        let owner_code: i16 = column(row, &SCAN_DUE_SCHEDULES, "owner")?;
        let owner = DueScheduleOwner::of_stored_code(owner_code);
        if let DueScheduleOwner::UnknownCode { code } = owner {
            tracing::warn!(
                schedule_name_id,
                owner_code = code,
                "the definition of schedule {schedule_name_id} stores the unknown owner code \
                 {code}; its refused fires count under the fallback schedule value"
            );
        }
        let next_fire_at: DateTime<Utc> = column(row, &SCAN_DUE_SCHEDULES, "next_fire_at")?;
        let firing_state_code: i16 = column(row, &SCAN_DUE_SCHEDULES, "firing_state")?;
        let firing_state =
            ScheduleFiringState::from_db_code(firing_state_code).ok_or_else(|| {
                BrokerError::RowDecode(RowDecodeError::Shape {
                    statement: SCAN_DUE_SCHEDULES.name(),
                    reason: format!("unknown schedule firing_state {firing_state_code}"),
                })
            })?;
        out.push(DueScheduleEntry {
            schedule_name_id,
            name,
            owner,
            next_fire_at,
            firing_state,
        });
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn due(owner: DueScheduleOwner) -> DueScheduleEntry {
        DueScheduleEntry {
            schedule_name_id: 7,
            name: "nightly".to_owned(),
            owner,
            next_fire_at: DateTime::<Utc>::UNIX_EPOCH,
            firing_state: ScheduleFiringState::Firing,
        }
    }

    /// A stored code of no owner is a value of its own, not an error of the scan,
    /// and its refused fires never show the name of the schedule.
    #[test]
    fn an_unknown_owner_code_changes_only_the_label_of_a_refused_fire() {
        let label = |code| due(DueScheduleOwner::of_stored_code(code)).refused_schedule();
        let name = "nightly".to_owned();
        assert_eq!(label(1), RefusedSchedule::OwnedByCode { name });
        assert_eq!(label(2), RefusedSchedule::OwnedByData);
        for code in [0, 3, -1] {
            assert_eq!(
                DueScheduleOwner::of_stored_code(code),
                DueScheduleOwner::UnknownCode { code }
            );
            assert_eq!(label(code), RefusedSchedule::NotRead);
        }
    }
}
