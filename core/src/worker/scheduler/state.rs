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

use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::schedules::ScheduleFiringState;
use crate::db::{CorePool, ParameterType, TypedStatement};
use crate::telemetry::worker::RefusedSchedule;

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

/// Owner of a schedule definition (`perennial_schedule_definitions.owner`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleOwner {
    Code,
    Data,
}

impl ScheduleOwner {
    pub(crate) const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::Code),
            2 => Some(Self::Data),
            _ => None,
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
    pub owner: ScheduleOwner,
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
    pub(crate) fn refused_schedule(&self) -> RefusedSchedule {
        match self.owner {
            ScheduleOwner::Code => RefusedSchedule::OwnedByCode {
                name: self.name.clone(),
            },
            ScheduleOwner::Data => RefusedSchedule::OwnedByData,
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

    let rows = query_on(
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
        let owner = ScheduleOwner::from_db_code(owner_code).ok_or_else(|| {
            BrokerError::RowDecode(RowDecodeError::Shape {
                statement: SCAN_DUE_SCHEDULES.name(),
                reason: format!("unknown schedule owner {owner_code}"),
            })
        })?;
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
