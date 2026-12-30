//! Which runs a loss of rows outside retention reaches.
//!
//! The partition pass writes the time of the latest loss into the id range
//! (`run_rows_lost_at`), in the transaction that makes the missing leaf again. A run
//! that is sent after that has its row in the new leaf. Without this rule one loss
//! would leave each later call of the same window without an answer.

use chrono::{DateTime, TimeDelta, Utc};
use uuid::Uuid;

use crate::history::identity::uuid7::uuid7_birth_at;
use perennial_core_model::core::defaults::MAX_CLIENT_CLOCK_SKEW_SECS;

/// Whether the loss at `lost_at` can have taken the row of `run_id`: the id is not
/// newer than the loss. The clock of the client that made the id can be ahead by
/// [`MAX_CLIENT_CLOCK_SKEW_SECS`]. An id with no time counts as reached. Pure.
pub(crate) fn loss_reaches(run_id: Uuid, lost_at: Option<DateTime<Utc>>) -> bool {
    match (lost_at, uuid7_birth_at(run_id)) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(lost_at), Some(birth)) => {
            birth - lost_at <= TimeDelta::seconds(MAX_CLIENT_CLOCK_SKEW_SECS)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::identity::uuid7::mint_task_id_at;

    #[test]
    fn a_loss_reaches_the_ids_up_to_it_and_the_allowed_clock_difference() {
        let lost_at = DateTime::from_timestamp_millis(1_790_000_000_000).expect("a time");
        let id_after = |millis: i64| {
            mint_task_id_at(lost_at.timestamp_millis() + millis).expect("an id at that time")
        };
        let skew = MAX_CLIENT_CLOCK_SKEW_SECS * 1_000;
        for (id, reached) in [
            (id_after(-86_400_000), true),
            (id_after(0), true),
            (id_after(skew), true),
            (id_after(skew + 1), false),
        ] {
            assert_eq!(loss_reaches(id, Some(lost_at)), reached, "{id}");
            assert!(!loss_reaches(id, None), "{id}: no loss");
        }
    }
}
