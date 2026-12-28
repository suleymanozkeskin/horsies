//! The reopening of a range that closed before its end.
//!
//! The close pass closes a range once its end, and the greatest clock skew of
//! a client after it, are in the past on the clock of the database server. A
//! server clock that jumped ahead and was set back leaves a range closed whose
//! end is still ahead. A closed range admits no send and no start, so without a
//! reopening every new run of the class is refused until the range ends.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::core_rows::{execute_in, StatementLog};
use crate::core::history::commands::CloseOptions;
use crate::core::history::errors::HistoryError;
use crate::core::history::partitions::catalog::checkout_maintenance;
use crate::core::history::partitions::retirement::try_id_range_lock_in;
use crate::db::{CorePool, IsolationLevel, ParameterType, TypedStatement};

/// The condition on the end is the opposite of the condition of the close pass,
/// so this statement never opens a range that closed after its end. The relay
/// opens such a range for a call that was committed before
/// ([`super::call_ranges`]).
static REOPEN_RANGE: TypedStatement = TypedStatement::new(
    "partition_reopen_range",
    "UPDATE perennial.perennial_partition_ranges \
     SET state = 1, closed_at = NULL \
     WHERE range_id = $1 AND state = 2 AND purged_at IS NULL \
       AND perennial.perennial_uuid_time(upper_id) + make_interval(secs => $2::double precision) \
           > perennial.perennial_now()",
    &[ParameterType::Int4, ParameterType::Float8],
);

/// What the reopening of a closed range did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RangeReopening {
    /// The range is open: it admits sends and starts again.
    Reopened,
    /// The range stays closed: its end passed, a purge marked it (an absent
    /// record of it is explained by retention), or it left the closed state.
    StaysClosed,
    /// Another session holds the id range lock; nothing was written, and the
    /// next coverage pass tries again.
    LockHeldByAnotherSession,
}

/// Opens the closed range `range_id` again when its end is still ahead and no
/// purge marked it, in one transaction under the tried id range lock (which a
/// close, a drop and a purge of the range hold too). A reopening is logged.
///
/// Errors: a statement failed ([`HistoryError::Statement`]); the transaction
/// rolled back.
pub(super) async fn reopen_range_before_its_end(
    pool: &CorePool,
    log: StatementLog,
    range_id: i32,
) -> Result<RangeReopening, HistoryError> {
    let skew_secs = CloseOptions::default().max_id_skew.as_secs_f64();
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_maintenance(pool, REOPEN_RANGE.name(), deadline).await?;
    let mut tx = conn.begin(IsolationLevel::ReadCommitted, deadline).await?;
    if !try_id_range_lock_in(&mut tx, log, range_id, deadline).await? {
        let _rolled = tx.rollback(deadline).await;
        return Ok(RangeReopening::LockHeldByAnotherSession);
    }
    let bound = REOPEN_RANGE
        .bind()
        .value(&range_id)
        .value(&skew_secs)
        .finish();
    let updated = execute_in(&mut tx, log, &bound, deadline).await?;
    tx.commit(deadline).await?;
    match updated {
        0 => Ok(RangeReopening::StaysClosed),
        _one => {
            tracing::warn!(
                range_id,
                "partition range {range_id} was closed before its end and is open again: the \
                 clock of the database server jumped ahead and was set back"
            );
            Ok(RangeReopening::Reopened)
        }
    }
}
