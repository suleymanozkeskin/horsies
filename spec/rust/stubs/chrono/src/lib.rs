//! Stand-in for `chrono` (no crates.io on this machine): `DateTime<Utc>` (the instants of Perennial), `NaiveDate`
//! and `Datelike`, for the programs that use them. Only `cargo check` runs.

use std::marker::PhantomData;

/// The UTC time zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Utc;

/// An instant in the time zone `Tz`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime<Tz> {
    zone: PhantomData<Tz>,
}

impl DateTime<Utc> {
    /// The calendar date of this instant in UTC.
    pub fn date_naive(&self) -> NaiveDate {
        unimplemented!("stand-in: only cargo check runs")
    }

    /// Whole seconds since the Unix epoch.
    pub fn timestamp(&self) -> i64 {
        unimplemented!("stand-in: only cargo check runs")
    }

    /// The text of this instant in RFC 3339.
    pub fn to_rfc3339(&self) -> String {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl std::ops::Add<std::time::Duration> for DateTime<Utc> {
    type Output = DateTime<Utc>;
    fn add(self, _length: std::time::Duration) -> DateTime<Utc> {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl std::ops::Sub<std::time::Duration> for DateTime<Utc> {
    type Output = DateTime<Utc>;
    fn sub(self, _length: std::time::Duration) -> DateTime<Utc> {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl std::fmt::Display for DateTime<Utc> {
    fn fmt(&self, _formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl serde::Serialize for DateTime<Utc> {}
impl<'de> serde::Deserialize<'de> for DateTime<Utc> {}

/// A calendar date with no time zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NaiveDate {
    days: i32,
}

impl NaiveDate {
    pub fn from_ymd_opt(year: i32, month: u32, day: u32) -> Option<NaiveDate> {
        let _ = (year, month, day);
        unimplemented!("stand-in: only cargo check runs")
    }

    pub fn pred_opt(&self) -> Option<NaiveDate> {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl std::fmt::Display for NaiveDate {
    fn fmt(&self, _formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl serde::Serialize for NaiveDate {}
impl<'de> serde::Deserialize<'de> for NaiveDate {}

/// The calendar fields of a date.
pub trait Datelike {
    fn year(&self) -> i32;
    fn month(&self) -> u32;
    fn day(&self) -> u32;
    fn iso_week(&self) -> IsoWeek;
}

/// An ISO 8601 week.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsoWeek {
    year: i32,
    week: u32,
}

impl IsoWeek {
    pub fn year(&self) -> i32 {
        self.year
    }

    pub fn week(&self) -> u32 {
        self.week
    }
}

impl Datelike for NaiveDate {
    fn year(&self) -> i32 {
        unimplemented!("stand-in: only cargo check runs")
    }
    fn month(&self) -> u32 {
        unimplemented!("stand-in: only cargo check runs")
    }
    fn day(&self) -> u32 {
        unimplemented!("stand-in: only cargo check runs")
    }
    fn iso_week(&self) -> IsoWeek {
        unimplemented!("stand-in: only cargo check runs")
    }
}

impl Datelike for DateTime<Utc> {
    fn year(&self) -> i32 {
        unimplemented!("stand-in: only cargo check runs")
    }
    fn month(&self) -> u32 {
        unimplemented!("stand-in: only cargo check runs")
    }
    fn day(&self) -> u32 {
        unimplemented!("stand-in: only cargo check runs")
    }
    fn iso_week(&self) -> IsoWeek {
        unimplemented!("stand-in: only cargo check runs")
    }
}
