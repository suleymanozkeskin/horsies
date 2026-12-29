//! Time zone text and local calendar dates. The real program uses chrono-tz (`Tz::name`, `str::parse::<Tz>`) and
//! chrono (`DateTime::with_timezone(..).date_naive()`); the local stand-in crates have no time zone arithmetic, so
//! these three functions are declared, not built here. No Perennial name.

use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;

/// The IANA name of `zone` (chrono-tz `Tz::name`).
pub fn zone_name(zone: Tz) -> &'static str {
    let _ = zone;
    todo!("chrono-tz: Tz::name")
}

/// The zone of an IANA name (chrono-tz `name.parse::<Tz>()`); `None` for a name that is no zone.
pub fn parse_zone(name: &str) -> Option<Tz> {
    let _ = name;
    todo!("chrono-tz: str::parse::<Tz>")
}

/// The calendar date of `instant` in `zone` (chrono `instant.with_timezone(&zone).date_naive()`).
pub fn local_date(instant: DateTime<Utc>, zone: Tz) -> NaiveDate {
    let _ = (instant, zone);
    todo!("chrono: DateTime::with_timezone")
}
