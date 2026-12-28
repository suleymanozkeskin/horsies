//! Time zone text and local calendar dates: chrono-tz names and chrono local dates. No Perennial name.

use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;

/// The IANA name of `zone`.
pub fn zone_name(zone: Tz) -> &'static str {
    zone.name()
}

/// The zone of an IANA name; `None` for a name that is no zone.
pub fn parse_zone(name: &str) -> Option<Tz> {
    name.parse::<Tz>().ok()
}

/// The calendar date of `instant` in `zone`.
pub fn local_date(instant: DateTime<Utc>, zone: Tz) -> NaiveDate {
    instant.with_timezone(&zone).date_naive()
}
