//! The age of the ids of a creating call.
//!
//! A first copy tests the clock of the client by the time of its ids: a new
//! id holds that clock. A call that retries a fault of the database keeps its
//! ids, so their time falls behind the database clock while the clock of the
//! client is right. The age of the ids tells the two apart.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};

use perennial_core_model::core::defaults::MAX_CLIENT_CLOCK_SKEW_SECS;

/// When the ids of a call were made, on the monotonic clock of the process.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MadeIds(Instant);

impl MadeIds {
    /// The ids are made now.
    pub(crate) fn now() -> Self {
        Self(Instant::now())
    }

    /// The ids of a call that has retried for `age`.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn ago(age: Duration) -> Self {
        Self(
            Instant::now()
                .checked_sub(age)
                .expect("the monotonic clock of the process is older than the age"),
        )
    }

    /// Whether the clock of the client is right when the time `id_time` of an
    /// id is too far from the database clock `db_now`: the id is only old.
    pub(crate) fn are_only_old(self, id_time: DateTime<Utc>, db_now: DateTime<Utc>) -> bool {
        client_clock_is_right(id_time, self.0.elapsed(), db_now)
    }
}

/// Whether the clock of the client is within the accepted skew of the database
/// clock `db_now`. The clock of the client now is the time `id_time` of an id
/// and the `age` of the id together. Pure.
fn client_clock_is_right(id_time: DateTime<Utc>, age: Duration, db_now: DateTime<Utc>) -> bool {
    let client_now = TimeDelta::from_std(age)
        .ok()
        .and_then(|age| id_time.checked_add_signed(age));
    match client_now {
        Some(client_now) => {
            (client_now - db_now).abs() <= TimeDelta::seconds(MAX_CLIENT_CLOCK_SKEW_SECS)
        }
        // An age outside the range of a date says nothing about the clock.
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SKEW: u64 = MAX_CLIENT_CLOCK_SKEW_SECS.unsigned_abs();

    #[test]
    fn the_clock_is_right_when_the_time_and_the_age_of_an_id_are_the_database_time() {
        let made = DateTime::<Utc>::from_timestamp(1_796_688_123, 0).expect("a time");
        let after = |seconds: u64| made + Duration::from_secs(seconds);
        for (age, db_now, right) in [
            (0, made, true),
            (0, after(SKEW), true),
            (0, after(SKEW + 1), false),
            (600, after(600), true),
            (600, after(600 + SKEW), true),
            (600, after(600 + SKEW + 1), false),
            (600 + SKEW, after(600), true),
            (600 + SKEW + 1, after(600), false),
        ] {
            assert_eq!(
                client_clock_is_right(made, Duration::from_secs(age), db_now),
                right,
                "an id of {age} s when the database clock is {db_now}"
            );
        }
        assert!(!client_clock_is_right(made, Duration::MAX, made));
    }
}
