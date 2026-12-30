use std::collections::HashSet;
use std::time::Duration;

use chrono::{NaiveTime, Timelike};
use chrono_tz::Tz;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::no_member_after_the_tag;
use crate::core::codec::{JsonText, JsonTextRefused, TextRule};
use crate::manifest_schema::IntBound;

// The bounds of the pattern fields. The rules of each pattern (`validate`)
// and the schema of the pattern text (`manifest_schema::SCHEDULE_PATTERN`)
// read them.

/// The length of an interval, in whole seconds (`>= 1` second, no upper cap).
pub const INTERVAL_EVERY_SECONDS: IntBound = IntBound {
    name: "INTERVAL_EVERY_SECONDS",
    min: 1,
    max: u64::MAX,
};

/// The seconds of one day.
pub(crate) const SECONDS_PER_DAY: u64 = 86_400;

/// The seconds of one hour.
pub(crate) const SECONDS_PER_HOUR: u64 = 3_600;

/// The seconds of one minute.
pub(crate) const SECONDS_PER_MINUTE: u64 = 60;

/// The minute of an hourly pattern.
pub const HOURLY_MINUTE: IntBound = IntBound {
    name: "HOURLY_MINUTE",
    min: 0,
    max: 59,
};

/// The second of an hourly pattern.
pub const HOURLY_SECOND: IntBound = IntBound {
    name: "HOURLY_SECOND",
    min: 0,
    max: 59,
};

/// The day of the month of a monthly pattern.
pub const MONTHLY_DAY: IntBound = IntBound {
    name: "MONTHLY_DAY",
    min: 1,
    max: 31,
};

/// The minute field of a cron pattern.
pub const CRON_MINUTE: IntBound = IntBound {
    name: "CRON_MINUTE",
    min: 0,
    max: 59,
};

/// The hour field of a cron pattern.
pub const CRON_HOUR: IntBound = IntBound {
    name: "CRON_HOUR",
    min: 0,
    max: 23,
};

/// The day-of-month field of a cron pattern.
pub const CRON_DAY_OF_MONTH: IntBound = IntBound {
    name: "CRON_DAY_OF_MONTH",
    min: 1,
    max: 31,
};

/// The numeric fields of a cron pattern, which [`CronNumericTerm`] serves.
const CRON_NUMERIC_FIELDS: [IntBound; 3] = [CRON_MINUTE, CRON_HOUR, CRON_DAY_OF_MONTH];

/// The first ordinal of the month field of a cron pattern (January).
pub const CRON_MONTH_FIRST: i64 = 1;

/// The last ordinal of the month field of a cron pattern (December).
pub const CRON_MONTH_LAST: i64 = 12;

/// The first ordinal of the day-of-week field of a cron pattern (Sunday).
pub const CRON_WEEKDAY_FIRST: i64 = 0;

/// The last ordinal of the day-of-week field of a cron pattern (Saturday).
pub const CRON_WEEKDAY_LAST: i64 = 6;

/// The ordinal span of the month field of a cron pattern.
pub const CRON_MONTH_SPAN: i64 = CRON_MONTH_LAST - CRON_MONTH_FIRST;

/// The ordinal span of the day-of-week field of a cron pattern.
pub const CRON_WEEKDAY_SPAN: i64 = CRON_WEEKDAY_LAST - CRON_WEEKDAY_FIRST;

/// A value, a range start or a range end of a [`CronNumericTerm`]: every
/// value of a numeric field. [`CronSchedule::validate`] checks the domain of
/// the field that holds the term.
pub const CRON_NUMERIC_VALUE: IntBound = widest_domain("CRON_NUMERIC_VALUE", &CRON_NUMERIC_FIELDS);

/// A step of a [`CronNumericTerm`]: 1 to the widest span of a numeric field.
/// [`CronSchedule::validate`] checks the span of the field that holds the
/// term.
pub const CRON_NUMERIC_STEP: IntBound = IntBound {
    name: "CRON_NUMERIC_STEP",
    min: 1,
    max: widest_span(&CRON_NUMERIC_FIELDS),
};

/// A step of a [`CronEnumTerm`]: 1 to the widest span of an enum field.
pub const CRON_ENUM_STEP: IntBound = IntBound {
    name: "CRON_ENUM_STEP",
    min: 1,
    max: larger_span(CRON_MONTH_SPAN, CRON_WEEKDAY_SPAN),
};

/// The bound that holds each of `bounds`: their least `min` and their
/// greatest `max`. Pure.
const fn widest_domain(name: &'static str, bounds: &[IntBound]) -> IntBound {
    let mut min = u64::MAX;
    let mut max = 0;
    let mut index = 0;
    while index < bounds.len() {
        if bounds[index].min < min {
            min = bounds[index].min;
        }
        if bounds[index].max > max {
            max = bounds[index].max;
        }
        index += 1;
    }
    IntBound { name, min, max }
}

/// The greatest span (`max - min`) of `bounds`. Pure.
const fn widest_span(bounds: &[IntBound]) -> u64 {
    let mut widest = 0;
    let mut index = 0;
    while index < bounds.len() {
        let span = bounds[index].max - bounds[index].min;
        if span > widest {
            widest = span;
        }
        index += 1;
    }
    widest
}

/// The larger of two ordinal spans, each 0 or more. Pure.
const fn larger_span(first: i64, second: i64) -> u64 {
    assert!(first >= 0 && second >= 0, "an ordinal span is 0 or more");
    match first > second {
        true => first as u64,
        false => second as u64,
    }
}

/// The domain of a cron field, signed as the terms hold their values. Each
/// cron bound is below 60. Pure.
pub const fn signed_domain(bound: IntBound) -> (i64, i64) {
    (bound.min as i64, bound.max as i64)
}

/// Check that `value`, the `field` of `pattern`, is inside `bound`. Pure.
///
/// Errors: the pattern, the field, the bound and the value, as text.
fn check_bound(pattern: &str, field: &str, bound: IntBound, value: u32) -> Result<(), String> {
    match (bound.min..=bound.max).contains(&u64::from(value)) {
        true => Ok(()),
        false => Err(format!(
            "{pattern} {field} must be between {} and {}, got {value}",
            bound.min, bound.max,
        )),
    }
}

/// Days of the week.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    perennial_core_derive::ManifestSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Weekday {
    Monday,
    Tuesday,
    Wednesday,
    Thursday,
    Friday,
    Saturday,
    Sunday,
}

/// Run a task every `every`: a length of time in whole seconds (`>= 1` second,
/// [`INTERVAL_EVERY_SECONDS`]).
///
/// The text form (a config file, the scheduler manifest) is
/// `{"every": "<ISO 8601 duration>"}` with days, hours, minutes and seconds
/// only: `PT30S`, `PT1M30S`, `P1DT2H`, `P365D`. The writer puts the largest
/// unit first and writes no zero part. The reader refuses years, months,
/// weeks, a fraction, a sign, a text without a part and an unknown member,
/// with a refusal that names the field `every` and the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::ManifestSchema)]
pub struct IntervalSchedule {
    /// The length of the interval, in whole seconds (`>= 1` second).
    #[manifest_schema(int_bound = INTERVAL_EVERY_SECONDS)]
    pub every: Duration,
}

impl IntervalSchedule {
    /// Check that `every` is a whole number of seconds `>= 1`
    /// ([`INTERVAL_EVERY_SECONDS`]). Pure.
    ///
    /// Errors: the field, the cause and the value, as text.
    pub fn validate(&self) -> Result<(), String> {
        let seconds = self.every.as_secs();
        match (
            self.every.subsec_nanos(),
            seconds >= INTERVAL_EVERY_SECONDS.min,
        ) {
            (0, true) => Ok(()),
            (0, false) => Err(format!(
                "IntervalSchedule every must be at least {} second, got {seconds} seconds",
                INTERVAL_EVERY_SECONDS.min,
            )),
            (_, _) => Err(format!(
                "IntervalSchedule every must be a whole number of seconds, got {}: schedules \
                 fire at whole seconds",
                interval_text(self.every),
            )),
        }
    }
}

/// The text form of [`IntervalSchedule`]: one member, `every`.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntervalScheduleText {
    every: String,
}

impl Serialize for IntervalSchedule {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        IntervalScheduleText {
            every: interval_text(self.every),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for IntervalSchedule {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = IntervalScheduleText::deserialize(deserializer)?;
        parse_interval_text(&text.every)
            .map(|every| IntervalSchedule { every })
            .map_err(serde::de::Error::custom)
    }
}

/// The most digits of one part of an interval text. Nine digits keep the
/// sum of the four parts far below `u64::MAX`.
const INTERVAL_TEXT_PART_DIGITS: usize = 9;

/// Why a text is not the length of an interval. Each variant holds the
/// text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum IntervalTextRefused {
    /// The text holds no part (`P`, `PT`, an empty text).
    #[error(
        "IntervalSchedule every '{text}' has no part: give days (D), hours (H), minutes (M) \
         or seconds (S), for example 'PT30S'"
    )]
    NoPart { text: String },
    /// The text has a sign (`-PT5S`, `P-1D`).
    #[error("IntervalSchedule every '{text}' has a sign: give a length without a sign")]
    Sign { text: String },
    /// A part has a fraction (`PT1.5S`).
    #[error("IntervalSchedule every '{text}' has a fraction: give whole seconds")]
    Fraction { text: String },
    /// A part has a unit other than days, hours, minutes and seconds: years
    /// (`Y`), months (`M` before `T`) or weeks (`W`).
    #[error(
        "IntervalSchedule every '{text}' has the unit '{unit}': give days (D), hours (H), \
         minutes (M) and seconds (S) only"
    )]
    UnitNotTaken { text: String, unit: char },
    /// A part has more than [`INTERVAL_TEXT_PART_DIGITS`] digits.
    #[error(
        "IntervalSchedule every '{text}' has a part of more than {INTERVAL_TEXT_PART_DIGITS} \
         digits"
    )]
    PartTooLong { text: String },
    /// The text breaks the form `P[nD][T[nH][nM][nS]]` in another way.
    #[error(
        "IntervalSchedule every '{text}' is not an ISO 8601 duration of the form \
         P[nD][T[nH][nM][nS]]"
    )]
    NotDurationText { text: String },
}

/// A section of an interval text: the part before `T`, or the part after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IntervalTextSection {
    /// Days (`D`).
    Date,
    /// Hours (`H`), minutes (`M`) and seconds (`S`), in this order.
    Time,
}

impl IntervalTextSection {
    /// The unit letters of the section, in their order, with their seconds.
    fn units(self) -> &'static [(char, u64)] {
        match self {
            IntervalTextSection::Date => &[('D', SECONDS_PER_DAY)],
            IntervalTextSection::Time => {
                &[('H', SECONDS_PER_HOUR), ('M', SECONDS_PER_MINUTE), ('S', 1)]
            }
        }
    }

    /// The refusal of `letter`, a letter that is not a next unit of the
    /// section.
    fn refusal(self, letter: char, text: &str) -> IntervalTextRefused {
        let text = text.to_owned();
        match (self, letter) {
            (_, 'Y' | 'W') | (IntervalTextSection::Date, 'M') => {
                IntervalTextRefused::UnitNotTaken { text, unit: letter }
            }
            (_, _) => IntervalTextRefused::NotDurationText { text },
        }
    }
}

/// The seconds of one section of an interval text, and its count of parts.
/// Each part is whole digits and one unit letter; the units come in the
/// order of the section, each one time at most. Pure.
fn section_seconds(
    section: &str,
    kind: IntervalTextSection,
    text: &str,
) -> Result<(u64, usize), IntervalTextRefused> {
    let units = kind.units();
    let (mut total, mut parts, mut next_unit) = (0_u64, 0_usize, 0_usize);
    let (mut number, mut digits) = (0_u64, 0_usize);
    for character in section.chars() {
        match character {
            '0'..='9' => {
                digits += 1;
                if digits > INTERVAL_TEXT_PART_DIGITS {
                    return Err(IntervalTextRefused::PartTooLong {
                        text: text.to_owned(),
                    });
                }
                number = number * 10 + u64::from(character as u8 - b'0');
            }
            '.' | ',' => {
                return Err(IntervalTextRefused::Fraction {
                    text: text.to_owned(),
                })
            }
            '+' | '-' => {
                return Err(IntervalTextRefused::Sign {
                    text: text.to_owned(),
                })
            }
            letter => {
                let found = units[next_unit..]
                    .iter()
                    .position(|(unit, _seconds)| *unit == letter);
                match (found, digits) {
                    (Some(offset), 1..) => {
                        total += number * units[next_unit + offset].1;
                        parts += 1;
                        next_unit += offset + 1;
                        (number, digits) = (0, 0);
                    }
                    (Some(_offset), 0) => {
                        return Err(IntervalTextRefused::NotDurationText {
                            text: text.to_owned(),
                        })
                    }
                    (None, _) => return Err(kind.refusal(letter, text)),
                }
            }
        }
    }
    match digits {
        0 => Ok((total, parts)),
        _ => Err(IntervalTextRefused::NotDurationText {
            text: text.to_owned(),
        }),
    }
}

/// The length that an interval text gives: `P[nD][T[nH][nM][nS]]` with
/// whole numbers. Pure.
///
/// It checks the form only: a length of zero parses, and
/// [`IntervalSchedule::validate`] refuses it.
///
/// Errors: [`IntervalTextRefused`], with the text.
pub(crate) fn parse_interval_text(text: &str) -> Result<Duration, IntervalTextRefused> {
    let body = match (text.strip_prefix('P'), text.chars().next()) {
        (Some(body), _) => body,
        (None, Some('+' | '-')) => {
            return Err(IntervalTextRefused::Sign {
                text: text.to_owned(),
            })
        }
        (None, None) => {
            return Err(IntervalTextRefused::NoPart {
                text: text.to_owned(),
            })
        }
        (None, Some(_first)) => {
            return Err(IntervalTextRefused::NotDurationText {
                text: text.to_owned(),
            })
        }
    };
    let (date, time) = match body.split_once('T') {
        Some((date, time)) => (date, Some(time)),
        None => (body, None),
    };
    let (date_seconds, date_parts) = section_seconds(date, IntervalTextSection::Date, text)?;
    let (time_seconds, time_parts) = match time {
        Some(time) => section_seconds(time, IntervalTextSection::Time, text)?,
        None => (0, 0),
    };
    match (date_parts, time, time_parts) {
        (0, None, _) | (0, Some(_), 0) => Err(IntervalTextRefused::NoPart {
            text: text.to_owned(),
        }),
        (_, Some(_), 0) => Err(IntervalTextRefused::NotDurationText {
            text: text.to_owned(),
        }),
        (_, _, _) => Ok(Duration::from_secs(date_seconds + time_seconds)),
    }
}

/// The interval text of `every`: days, hours, minutes and seconds, the
/// largest unit first, no zero part (`PT1M30S`, `P1DT2H`, `P365D`). A
/// length of zero is `PT0S`. A fraction of a second is written as a
/// decimal of the seconds part (`PT1.5S`), so the reader refuses it and the
/// value is not cut. Pure.
pub(crate) fn interval_text(every: Duration) -> String {
    let seconds = every.as_secs();
    let days = seconds / SECONDS_PER_DAY;
    let hours = seconds % SECONDS_PER_DAY / SECONDS_PER_HOUR;
    let minutes = seconds % SECONDS_PER_HOUR / SECONDS_PER_MINUTE;
    let whole_seconds = seconds % SECONDS_PER_MINUTE;
    let date = match days {
        0 => String::new(),
        _ => format!("{days}D"),
    };
    let mut time = String::new();
    for (value, unit) in [(hours, 'H'), (minutes, 'M')] {
        match value {
            0 => {}
            _ => time.push_str(&format!("{value}{unit}")),
        }
    }
    match (whole_seconds, every.subsec_nanos()) {
        (0, 0) => {}
        (_, 0) => time.push_str(&format!("{whole_seconds}S")),
        (_, nanos) => {
            let fraction = format!("{nanos:09}");
            time.push_str(&format!(
                "{whole_seconds}.{}S",
                fraction.trim_end_matches('0')
            ));
        }
    }
    match (date.is_empty(), time.is_empty()) {
        (true, true) => "PT0S".to_owned(),
        (false, true) => format!("P{date}"),
        (_, false) => format!("P{date}T{time}"),
    }
}

/// The second of an hourly pattern that gives none.
const fn default_hourly_second() -> u32 {
    0
}

/// Run task every hour at a specific minute and second.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct HourlySchedule {
    /// Minute of the hour (0–59).
    #[manifest_schema(int_bound = HOURLY_MINUTE)]
    pub minute: u32,
    /// Second of the minute (0–59).
    #[serde(default = "default_hourly_second")]
    #[manifest_schema(int_bound = HOURLY_SECOND)]
    pub second: u32,
}

impl HourlySchedule {
    /// Validate that minute is 0–59 and second is 0–59.
    ///
    /// Matches Python's `Field(ge=0, le=59)` constraints.
    pub fn validate(&self) -> Result<(), String> {
        check_bound("HourlySchedule", "minute", HOURLY_MINUTE, self.minute)?;
        check_bound("HourlySchedule", "second", HOURLY_SECOND, self.second)
    }
}

/// Check that a pattern's time of day is a whole second. Slots fire at whole
/// seconds (Python refuses a `time` with microseconds at config), so the
/// calculator never sees a fraction of a second. A leap second
/// (`23:59:60`, a nanosecond count of one second or more) has no Python form
/// and is refused too. Pure.
///
/// Errors: the pattern, the time and the fix, as text.
fn validate_whole_second(pattern: &str, time: NaiveTime) -> Result<(), String> {
    match time.nanosecond() {
        0 => Ok(()),
        _ => Err(format!(
            "{pattern} time must be a whole second, got {time}: schedules fire at whole seconds; \
             give the time without a fraction of a second",
        )),
    }
}

/// Run task every day at a specific time.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct DailySchedule {
    /// Time of day to run (HH:MM:SS), in whole seconds, in the schedule's
    /// timezone.
    pub time: NaiveTime,
}

impl DailySchedule {
    /// Validate that the time is a whole second.
    pub fn validate(&self) -> Result<(), String> {
        validate_whole_second("DailySchedule", self.time)
    }
}

/// Run task on specific days of the week at a specific time.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct WeeklySchedule {
    /// Days of the week to run (at least one, each one time).
    pub weekdays: Vec<Weekday>,
    /// Time of day to run, in whole seconds, in the schedule's timezone.
    pub time: NaiveTime,
}

impl WeeklySchedule {
    /// Validate that the weekdays list is non-empty and contains no
    /// duplicates, and that the time is a whole second.
    pub fn validate(&self) -> Result<(), String> {
        if self.weekdays.is_empty() {
            return Err("WeeklySchedule requires at least one weekday".to_owned());
        }
        let unique: HashSet<&Weekday> = self.weekdays.iter().collect();
        if unique.len() != self.weekdays.len() {
            return Err(format!(
                "WeeklySchedule has duplicate weekdays: {:?}",
                self.weekdays,
            ));
        }
        validate_whole_second("WeeklySchedule", self.time)
    }
}

/// Run task on a specific day of the month at a specific time.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct MonthlySchedule {
    /// Day of the month (1–31). A month without this day has no slot.
    #[manifest_schema(int_bound = MONTHLY_DAY)]
    pub day_of_month: u32,
    /// Time of day to run, in whole seconds, in the schedule's timezone.
    pub time: NaiveTime,
}

impl MonthlySchedule {
    /// Validate that `day_of_month` is 1–31 and that the time is a whole
    /// second.
    ///
    /// Matches Python's `Field(ge=1, le=31)` constraint.
    pub fn validate(&self) -> Result<(), String> {
        check_bound(
            "MonthlySchedule",
            "day_of_month",
            MONTHLY_DAY,
            self.day_of_month,
        )?;
        validate_whole_second("MonthlySchedule", self.time)
    }
}

/// Months of the year.
///
/// Snake-case string values keep the serialized form stable, mirroring
/// [`Weekday`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    perennial_core_derive::ManifestSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Month {
    January,
    February,
    March,
    April,
    May,
    June,
    July,
    August,
    September,
    October,
    November,
    December,
}

/// Canonical ordinal for enum-domain cron fields: the number of the value in
/// a crontab text.
///
/// Month is January=1..December=12; Weekday is Sunday=0..Saturday=6 (matching
/// `chrono::Weekday::num_days_from_sunday`). A single source of truth shared by
/// validation and the scheduler matcher.
pub trait CronOrdinal: Copy {
    /// Ordinal value used for range/step semantics.
    fn cron_ordinal(self) -> i64;

    /// The ordinal of this value as the last value of a range that starts at
    /// `start`: a week that starts after Sunday ends with the Sunday 7.
    fn ordinal_as_range_end(self, start: Self) -> i64;

    /// The ordinal in the domain of the field of the ordinal `reached` in a
    /// range: the Sunday 7 is the Sunday 0.
    fn domain_ordinal(reached: i64) -> i64;
}

impl CronOrdinal for Month {
    fn cron_ordinal(self) -> i64 {
        match self {
            Month::January => 1,
            Month::February => 2,
            Month::March => 3,
            Month::April => 4,
            Month::May => 5,
            Month::June => 6,
            Month::July => 7,
            Month::August => 8,
            Month::September => 9,
            Month::October => 10,
            Month::November => 11,
            Month::December => 12,
        }
    }

    fn ordinal_as_range_end(self, _start: Self) -> i64 {
        self.cron_ordinal()
    }

    fn domain_ordinal(reached: i64) -> i64 {
        reached
    }
}

/// The days of a week: the ordinal of the Sunday that ends a week.
const CRON_WEEKDAYS: i64 = CRON_WEEKDAY_LAST + 1;

impl CronOrdinal for Weekday {
    fn cron_ordinal(self) -> i64 {
        match self {
            Weekday::Sunday => 0,
            Weekday::Monday => 1,
            Weekday::Tuesday => 2,
            Weekday::Wednesday => 3,
            Weekday::Thursday => 4,
            Weekday::Friday => 5,
            Weekday::Saturday => 6,
        }
    }

    fn ordinal_as_range_end(self, start: Self) -> i64 {
        let ends_a_week_after_its_start =
            self.cron_ordinal() == CRON_WEEKDAY_FIRST && start.cron_ordinal() != CRON_WEEKDAY_FIRST;
        match ends_a_week_after_its_start {
            true => CRON_WEEKDAYS,
            false => self.cron_ordinal(),
        }
    }

    fn domain_ordinal(reached: i64) -> i64 {
        reached % CRON_WEEKDAYS
    }
}

/// Leap-aware maximum day for a month ordinal (February allows 29). Used by the
/// construction-time satisfiability check.
fn month_max_days(month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 29,
        _ => 0,
    }
}

/// The step of a cron range that gives none.
const fn default_cron_step() -> u32 {
    1
}

/// Cron term over an integer field (minute, hour, day-of-month).
///
/// Per-field domain bounds are enforced by [`CronSchedule::validate`], which
/// names the offending field — the variants are domain-agnostic. Wire tags
/// match the Python implementation (`every`/`step`/`values`/`range`).
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CronNumericTerm {
    /// `*` — every value in the field's domain.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    Every,
    /// `*/n` — every nth value across the field's full domain (anchored at the
    /// domain start). `step` must be <= the field span.
    Step {
        #[manifest_schema(int_bound = CRON_NUMERIC_STEP)]
        step: u32,
    },
    /// `a,b,c` — an explicit set of integer values.
    Values {
        #[manifest_schema(int_bound = CRON_NUMERIC_VALUE)]
        values: Vec<i64>,
    },
    /// `a-b` or `a-b/n` — an inclusive integer range with an optional step.
    Range {
        #[manifest_schema(int_bound = CRON_NUMERIC_VALUE)]
        start: i64,
        #[manifest_schema(int_bound = CRON_NUMERIC_VALUE)]
        end: i64,
        #[serde(default = "default_cron_step")]
        #[manifest_schema(int_bound = CRON_NUMERIC_STEP)]
        step: u32,
    },
}

/// Cron term over an enum field (`Month` or `Weekday`), generic over the enum
/// type so month and day-of-week stay distinct on the type level.
///
/// Wire tags match the Python implementation
/// (`every`/`enum_values`/`enum_range`/`enum_step`).
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[manifest_schema(uses(Weekday, Month))]
pub enum CronEnumTerm<T> {
    /// `*` — every value in the field's domain.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    Every,
    /// `a,b,c` — explicit enum values.
    EnumValues { values: Vec<T> },
    /// `a-b` or `a-b/n` — inclusive range by canonical ordinal, optional step.
    EnumRange {
        start: T,
        end: T,
        #[serde(default = "default_cron_step")]
        #[manifest_schema(int_bound = CRON_ENUM_STEP)]
        step: u32,
    },
    /// `*/n` — every nth value across the field's full domain, by ordinal.
    EnumStep {
        #[manifest_schema(int_bound = CRON_ENUM_STEP)]
        step: u32,
    },
}

/// Day dimension selector.
///
/// A single sum type forces an explicit choice when both day-of-month and
/// day-of-week are restricted, eliminating cron's silent OR ambiguity.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DaySelector {
    /// Both day-of-month and day-of-week unrestricted.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    EveryDay,
    /// Restrict by day-of-month only.
    ByMonthDay { day_of_month: Vec<CronNumericTerm> },
    /// Restrict by day-of-week only.
    ByWeekday {
        day_of_week: Vec<CronEnumTerm<Weekday>>,
    },
    /// Fire when day-of-month OR day-of-week matches (cron's "13th or Friday").
    EitherDay {
        day_of_month: Vec<CronNumericTerm>,
        day_of_week: Vec<CronEnumTerm<Weekday>>,
    },
    /// Fire only when day-of-month AND day-of-week both match (intersection).
    BothDays {
        day_of_month: Vec<CronNumericTerm>,
        day_of_week: Vec<CronEnumTerm<Weekday>>,
    },
}

/// Typed 5-field cron-style schedule (with step extensions).
///
/// Expresses what a `minute hour day-of-month month day-of-week` crontab line
/// can, through typed fields instead of a cron-expression string. Fires at
/// second :00 (minute granularity). The `day` field collapses day-of-month and
/// day-of-week into an explicit [`DaySelector`].
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct CronSchedule {
    /// Minute field terms (0–59).
    pub minute: Vec<CronNumericTerm>,
    /// Hour field terms (0–23).
    pub hour: Vec<CronNumericTerm>,
    /// Month field terms.
    pub month: Vec<CronEnumTerm<Month>>,
    /// Day-of-month / day-of-week selector.
    pub day: DaySelector,
}

/// Build a field-scoped validation error message.
fn invalid_cron_field(field: &str, detail: &str) -> String {
    format!("invalid cron '{}' field: {}", field, detail)
}

/// Validate integer-domain terms against the field's `domain`.
fn validate_numeric_terms(
    terms: &[CronNumericTerm],
    field: &str,
    domain: IntBound,
) -> Result<(), String> {
    let (lo, hi) = signed_domain(domain);
    let span = hi - lo;
    for term in terms {
        match term {
            CronNumericTerm::Every => {}
            CronNumericTerm::Step { step } => {
                if *step == 0 {
                    return Err(invalid_cron_field(field, "step must be >= 1"));
                }
                if *step as i64 > span {
                    return Err(invalid_cron_field(
                        field,
                        &format!(
                            "step {} exceeds the {} span {}; use explicit values instead",
                            step, field, span,
                        ),
                    ));
                }
            }
            CronNumericTerm::Values { values } => {
                if values.is_empty() {
                    return Err(invalid_cron_field(field, "values must not be empty"));
                }
                for value in values {
                    if *value < lo || *value > hi {
                        return Err(invalid_cron_field(
                            field,
                            &format!("value {} out of range {}-{}", value, lo, hi),
                        ));
                    }
                }
            }
            CronNumericTerm::Range { start, end, step } => {
                if *step == 0 {
                    return Err(invalid_cron_field(field, "range step must be >= 1"));
                }
                if *start < lo || *start > hi {
                    return Err(invalid_cron_field(
                        field,
                        &format!("range start {} out of range {}-{}", start, lo, hi),
                    ));
                }
                if *end < lo || *end > hi {
                    return Err(invalid_cron_field(
                        field,
                        &format!("range end {} out of range {}-{}", end, lo, hi),
                    ));
                }
                if start > end {
                    return Err(invalid_cron_field(
                        field,
                        &format!("range start {} exceeds end {}", start, end),
                    ));
                }
                if *step as i64 > span {
                    return Err(invalid_cron_field(
                        field,
                        &format!("range step {} exceeds span {}", step, span),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Validate enum-domain terms: range ordering (no wrap-around) and step span.
///
/// Enum values are in-domain by construction, so only ordering and step bounds
/// need checking. `span` is the field's ordinal span (`CRON_MONTH_SPAN` for month,
/// `CRON_WEEKDAY_SPAN` for day-of-week).
fn validate_enum_terms<T: CronOrdinal + std::fmt::Debug>(
    terms: &[CronEnumTerm<T>],
    field: &str,
    span: i64,
) -> Result<(), String> {
    for term in terms {
        match term {
            CronEnumTerm::Every => {}
            CronEnumTerm::EnumStep { step } => {
                if *step == 0 {
                    return Err(invalid_cron_field(field, "step must be >= 1"));
                }
                if *step as i64 > span {
                    return Err(invalid_cron_field(
                        field,
                        &format!("step {} exceeds the {} span {}", step, field, span),
                    ));
                }
            }
            CronEnumTerm::EnumValues { values } => {
                if values.is_empty() {
                    return Err(invalid_cron_field(field, "values must not be empty"));
                }
            }
            CronEnumTerm::EnumRange { start, end, step } => {
                if *step == 0 {
                    return Err(invalid_cron_field(field, "range step must be >= 1"));
                }
                if start.cron_ordinal() > end.ordinal_as_range_end(*start) {
                    return Err(invalid_cron_field(
                        field,
                        &format!(
                            "range start {:?} comes after end {:?}; \
                             wrap-around ranges are not allowed, use explicit values",
                            start, end,
                        ),
                    ));
                }
                if *step as i64 > span {
                    return Err(invalid_cron_field(
                        field,
                        &format!("range step {} exceeds span {}", step, span),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Validate the day dimension's contained day-of-month / day-of-week terms.
fn validate_day_selector(day: &DaySelector) -> Result<(), String> {
    match day {
        DaySelector::EveryDay => Ok(()),
        DaySelector::ByMonthDay { day_of_month } => {
            if day_of_month.is_empty() {
                return Err(invalid_cron_field(
                    "day_of_month",
                    "must have at least one term",
                ));
            }
            validate_numeric_terms(day_of_month, "day_of_month", CRON_DAY_OF_MONTH)
        }
        DaySelector::ByWeekday { day_of_week } => {
            if day_of_week.is_empty() {
                return Err(invalid_cron_field(
                    "day_of_week",
                    "must have at least one term",
                ));
            }
            validate_enum_terms(day_of_week, "day_of_week", CRON_WEEKDAY_SPAN)
        }
        DaySelector::EitherDay {
            day_of_month,
            day_of_week,
        }
        | DaySelector::BothDays {
            day_of_month,
            day_of_week,
        } => {
            if day_of_month.is_empty() {
                return Err(invalid_cron_field(
                    "day_of_month",
                    "must have at least one term",
                ));
            }
            if day_of_week.is_empty() {
                return Err(invalid_cron_field(
                    "day_of_week",
                    "must have at least one term",
                ));
            }
            validate_numeric_terms(day_of_month, "day_of_month", CRON_DAY_OF_MONTH)?;
            validate_enum_terms(day_of_week, "day_of_week", CRON_WEEKDAY_SPAN)
        }
    }
}

/// Reject schedules whose month × day-of-month combination can never occur.
///
/// Only `ByMonthDay` and `BothDays` constrain day-of-month such that the
/// schedule can be empty (e.g. February + day 30). `EitherDay` always fires via
/// its weekday branch; `ByWeekday`/`EveryDay` are always satisfiable.
fn validate_satisfiable(month: &[CronEnumTerm<Month>], day: &DaySelector) -> Result<(), String> {
    let day_of_month = match day {
        DaySelector::ByMonthDay { day_of_month } | DaySelector::BothDays { day_of_month, .. } => {
            day_of_month
        }
        DaySelector::EveryDay | DaySelector::ByWeekday { .. } | DaySelector::EitherDay { .. } => {
            return Ok(())
        }
    };
    let month_set = expand_enum_field(month, CRON_MONTH_FIRST, CRON_MONTH_LAST);
    let (day_lo, day_hi) = signed_domain(CRON_DAY_OF_MONTH);
    let dom_set = expand_numeric_field(day_of_month, day_lo, day_hi);
    let feasible = month_set
        .iter()
        .any(|m| dom_set.iter().any(|d| *d <= month_max_days(*m)));
    if !feasible {
        let mut months: Vec<i64> = month_set.iter().copied().collect();
        months.sort_unstable();
        let mut days: Vec<i64> = dom_set.iter().copied().collect();
        days.sort_unstable();
        return Err(format!(
            "cron schedule can never fire: no selected day-of-month exists in any \
             selected month (months: {:?}, days-of-month: {:?})",
            months, days,
        ));
    }
    Ok(())
}

/// Expand numeric terms into the concrete set of matched values in `[lo, hi]`.
///
/// Shared by validation (satisfiability) and the scheduler matcher so term
/// expansion is never reimplemented. `step` is clamped to >= 1 defensively;
/// validation rejects step 0 before this is reachable on a real config.
pub fn expand_numeric_field(terms: &[CronNumericTerm], lo: i64, hi: i64) -> HashSet<i64> {
    let mut result = HashSet::new();
    for term in terms {
        match term {
            CronNumericTerm::Every => {
                result.extend(lo..=hi);
            }
            CronNumericTerm::Step { step } => {
                let step = (*step as i64).max(1);
                let mut value = lo;
                while value <= hi {
                    result.insert(value);
                    value += step;
                }
            }
            CronNumericTerm::Values { values } => {
                result.extend(values.iter().copied().filter(|v| *v >= lo && *v <= hi));
            }
            CronNumericTerm::Range { start, end, step } => {
                let step = (*step as i64).max(1);
                let mut value = *start;
                while value <= *end {
                    if value >= lo && value <= hi {
                        result.insert(value);
                    }
                    value += step;
                }
            }
        }
    }
    result
}

/// Expand enum terms into the concrete set of ordinals in `[lo, hi]`.
///
/// Month ordinals run from `CRON_MONTH_FIRST` to `CRON_MONTH_LAST`, weekday
/// ordinals from `CRON_WEEKDAY_FIRST` to `CRON_WEEKDAY_LAST`. Shared by validation and the
/// scheduler matcher.
pub fn expand_enum_field<T: CronOrdinal>(
    terms: &[CronEnumTerm<T>],
    lo: i64,
    hi: i64,
) -> HashSet<i64> {
    let mut result = HashSet::new();
    for term in terms {
        match term {
            CronEnumTerm::Every => {
                result.extend(lo..=hi);
            }
            CronEnumTerm::EnumStep { step } => {
                let step = (*step as i64).max(1);
                let mut value = lo;
                while value <= hi {
                    result.insert(value);
                    value += step;
                }
            }
            CronEnumTerm::EnumValues { values } => {
                result.extend(values.iter().map(|v| v.cron_ordinal()));
            }
            CronEnumTerm::EnumRange { start, end, step } => {
                let step = (*step as i64).max(1);
                let mut value = start.cron_ordinal();
                let end = end.ordinal_as_range_end(*start);
                while value <= end {
                    result.insert(T::domain_ordinal(value));
                    value += step;
                }
            }
        }
    }
    result
}

impl CronSchedule {
    /// Validate per-field domains, range ordering, step span, and month ×
    /// day-of-month satisfiability.
    ///
    /// Returns the first error encountered (single-error style, consistent with
    /// the other schedule pattern validators in this module).
    pub fn validate(&self) -> Result<(), String> {
        if self.minute.is_empty() {
            return Err(invalid_cron_field("minute", "must have at least one term"));
        }
        if self.hour.is_empty() {
            return Err(invalid_cron_field("hour", "must have at least one term"));
        }
        if self.month.is_empty() {
            return Err(invalid_cron_field("month", "must have at least one term"));
        }
        validate_numeric_terms(&self.minute, "minute", CRON_MINUTE)?;
        validate_numeric_terms(&self.hour, "hour", CRON_HOUR)?;
        validate_enum_terms(&self.month, "month", CRON_MONTH_SPAN)?;
        validate_day_selector(&self.day)?;
        validate_satisfiable(&self.month, &self.day)?;
        Ok(())
    }
}

/// Union of all schedule pattern types. The text form names the pattern in
/// the member `kind` (`{"kind": "interval", "every": "PT30S"}`).
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SchedulePattern {
    Interval(IntervalSchedule),
    Hourly(HourlySchedule),
    Daily(DailySchedule),
    Weekly(WeeklySchedule),
    Monthly(MonthlySchedule),
    Cron(CronSchedule),
}

impl SchedulePattern {
    /// Check the bounds and the rules of the pattern: the interval length,
    /// hourly and monthly ranges, unique weekly weekdays, cron terms, and a
    /// daily, weekly or monthly time of day in whole seconds. Pure.
    ///
    /// Errors: the first broken rule, as text.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            SchedulePattern::Interval(interval) => interval.validate(),
            SchedulePattern::Hourly(hourly) => hourly.validate(),
            SchedulePattern::Daily(daily) => daily.validate(),
            SchedulePattern::Weekly(weekly) => weekly.validate(),
            SchedulePattern::Monthly(monthly) => monthly.validate(),
            SchedulePattern::Cron(cron) => cron.validate(),
        }
    }
}

/// Definition of a scheduled task.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSchedule {
    /// Unique schedule identifier.
    pub name: String,
    /// Task to execute (must be registered).
    pub task_name: String,
    /// Schedule pattern defining when the task runs.
    pub pattern: SchedulePattern,
    /// The task input as its JSON text, stored as the task row's `input`.
    /// `None` (no member, or `null` in a config text) is a task without
    /// input. The builder writes the text with the strict writer, so an
    /// integer outside the `i64` and `u64` range keeps every digit. A config
    /// text of any serde format (TOML, JSON) gives the member's value, which
    /// the read writes with the same writer: there an integer must fit `i64`
    /// or `u64`, because serde_json's untyped read gives a wider one as an
    /// `f64`. It replaced `args` and `kwargs`; a config that names either is
    /// refused as an unknown key.
    #[serde(
        default,
        deserialize_with = "crate::core::codec::optional_json_text_of_any_format"
    )]
    pub input: Option<JsonText>,
    /// The queue of each slot (None = the task's queue).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
    /// Whether this schedule is active.
    #[serde(default = "default_schedule_enabled")]
    pub enabled: bool,
    /// Timezone for schedule evaluation.
    #[serde(default = "default_timezone")]
    pub timezone: String,
    /// Execute missed runs if scheduler was down.
    #[serde(default)]
    pub catch_up_missed: bool,

    /// Maximum runs to enqueue per scheduler tick when catch_up_missed is true.
    #[serde(default = "default_max_catch_up_runs")]
    pub max_catch_up_runs: u32,
}

impl TaskSchedule {
    /// Create a scheduled task with the required fields and library defaults
    /// for everything else.
    pub fn new(
        name: impl Into<String>,
        task_name: impl Into<String>,
        pattern: SchedulePattern,
    ) -> Self {
        Self {
            name: name.into(),
            task_name: task_name.into(),
            pattern,
            input: None,
            queue: None,
            enabled: default_schedule_enabled(),
            timezone: default_timezone(),
            catch_up_missed: false,
            max_catch_up_runs: default_max_catch_up_runs(),
        }
    }

    /// Set the input to the JSON text of `input`, the task's input value,
    /// written by the core's strict writer, the writer of every stored
    /// form: compact, each float as Python writes it, an integer of any
    /// width with all its digits. Pure.
    ///
    /// Errors: [`JsonTextRefused`] for a value that does not write as JSON
    /// (a non-finite float, a map key that is not a text, a `Serialize`
    /// impl that fails) or whose text breaks the strict read rule (deeper
    /// than [`crate::core::codec::MAX_JSON_DEPTH`] levels, an integer of
    /// more than [`crate::core::codec::MAX_INT_DIGITS`] digits, a repeated
    /// key). The schedule is dropped with the error.
    pub fn input<T: Serialize>(mut self, input: &T) -> Result<Self, JsonTextRefused> {
        self.input = Some(JsonText::of(input, TextRule::UserValue)?);
        Ok(self)
    }

    /// Send each slot to `queue` in place of the task's queue.
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = timezone.into();
        self
    }

    pub fn catch_up_missed(mut self, catch_up_missed: bool) -> Self {
        self.catch_up_missed = catch_up_missed;
        self
    }

    pub fn max_catch_up_runs(mut self, max_catch_up_runs: u32) -> Self {
        self.max_catch_up_runs = max_catch_up_runs;
        self
    }
}

/// The default of [`TaskSchedule::max_catch_up_runs`].
pub const DEFAULT_MAX_CATCH_UP_RUNS: u32 = 100;

/// The default of [`TaskSchedule::enabled`].
pub const DEFAULT_SCHEDULE_ENABLED: bool = true;

/// The default of [`TaskSchedule::timezone`].
pub const DEFAULT_SCHEDULE_TIMEZONE: &str = "UTC";

/// The default of [`ScheduleConfig::check_interval_seconds`].
pub const DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS: u32 = 1;

fn default_max_catch_up_runs() -> u32 {
    DEFAULT_MAX_CATCH_UP_RUNS
}

fn default_schedule_enabled() -> bool {
    DEFAULT_SCHEDULE_ENABLED
}

fn default_true() -> bool {
    true
}
fn default_timezone() -> String {
    DEFAULT_SCHEDULE_TIMEZONE.to_owned()
}

/// Scheduler configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleConfig {
    /// Master scheduler enable switch.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// List of scheduled tasks.
    #[serde(default)]
    pub schedules: Vec<TaskSchedule>,
    /// Scheduler check interval in seconds (1–60).
    #[serde(default = "default_check_interval")]
    pub check_interval_seconds: u32,
}

impl Default for ScheduleConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            schedules: Vec::new(),
            check_interval_seconds: default_check_interval(),
        }
    }
}

impl ScheduleConfig {
    /// Create a `ScheduleConfig` with the provided schedules and default
    /// scheduler settings.
    pub fn new(schedules: Vec<TaskSchedule>) -> Self {
        Self {
            schedules,
            ..Self::default()
        }
    }

    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn check_interval_seconds(mut self, seconds: u32) -> Self {
        self.check_interval_seconds = seconds;
        self
    }

    /// Validate the schedule configuration and return the first error.
    ///
    /// The same checks as [`ScheduleConfig::errors`].
    pub fn validate(&self) -> Result<(), String> {
        match self.errors().into_iter().next() {
            Some(first) => Err(first),
            None => Ok(()),
        }
    }

    /// Every error of the schedule configuration, in config order.
    ///
    /// Checks:
    /// - `check_interval_seconds` is between 1 and 60 (matching Python `Field(ge=1, le=60)`)
    /// - All schedule names are unique
    /// - Individual schedule patterns are valid (interval length, hourly/monthly ranges,
    ///   weekly weekday uniqueness)
    /// - Each timezone is an IANA name
    /// - Each `max_catch_up_runs` is at least 1 (up to PostgreSQL `integer` storage ceiling)
    pub fn errors(&self) -> Vec<String> {
        let mut errors = Vec::new();

        // check_interval_seconds bounds (Python: ge=1, le=60)
        if !(1..=60).contains(&self.check_interval_seconds) {
            errors.push(format!(
                "check_interval_seconds must be between 1 and 60, got {}",
                self.check_interval_seconds,
            ));
        }

        // Unique schedule names
        let mut seen_names = HashSet::with_capacity(self.schedules.len());
        for schedule in &self.schedules {
            if !seen_names.insert(&schedule.name) {
                errors.push(format!(
                    "duplicate schedule name '{}' — each schedule must have a unique name",
                    schedule.name,
                ));
            }
        }

        // Validate individual schedule patterns, timezones and catch-up bounds
        for schedule in &self.schedules {
            if let Err(pattern_error) = schedule.pattern.validate() {
                errors.push(format!("schedule '{}': {}", schedule.name, pattern_error));
            }

            if schedule.timezone.parse::<Tz>().is_err() {
                errors.push(format!(
                    "schedule '{}': invalid timezone '{}' — \
                     use an IANA timezone name (e.g. 'America/New_York', 'UTC')",
                    schedule.name, schedule.timezone,
                ));
            }

            if !(MAX_CATCH_UP_RUNS_MIN..=MAX_CATCH_UP_RUNS_MAX)
                .contains(&schedule.max_catch_up_runs)
            {
                errors.push(format!(
                    "schedule '{}': max_catch_up_runs must be between {} and {}, got {}",
                    schedule.name,
                    MAX_CATCH_UP_RUNS_MIN,
                    MAX_CATCH_UP_RUNS_MAX,
                    schedule.max_catch_up_runs,
                ));
            }
        }

        errors
    }
}

/// Smallest `TaskSchedule::max_catch_up_runs` (`>= 1`).
pub const MAX_CATCH_UP_RUNS_MIN: u32 = 1;

/// Largest `TaskSchedule::max_catch_up_runs` (PostgreSQL `integer` storage ceiling).
pub const MAX_CATCH_UP_RUNS_MAX: u32 = i32::MAX as u32;

fn default_check_interval() -> u32 {
    DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// An interval of `seconds` whole seconds.
    fn every_seconds(seconds: u64) -> IntervalSchedule {
        IntervalSchedule {
            every: Duration::from_secs(seconds),
        }
    }

    #[test]
    fn an_interval_inside_the_bound_is_valid() {
        for seconds in [
            INTERVAL_EVERY_SECONDS.min,
            90,
            SECONDS_PER_DAY,
            365 * SECONDS_PER_DAY,
            730 * SECONDS_PER_DAY,
        ] {
            assert_eq!(every_seconds(seconds).validate(), Ok(()), "{seconds}");
        }
        assert_eq!(INTERVAL_EVERY_SECONDS.max, u64::MAX);
    }

    #[test]
    fn an_interval_of_zero_is_refused() {
        let error = every_seconds(0).validate().unwrap_err();
        assert_eq!(
            error,
            "IntervalSchedule every must be at least 1 second, got 0 seconds"
        );
    }

    #[test]
    fn an_interval_with_a_fraction_of_a_second_is_refused() {
        for every in [Duration::from_millis(1_500), Duration::from_nanos(1)] {
            let error = IntervalSchedule { every }.validate().unwrap_err();
            assert!(
                error.starts_with("IntervalSchedule every must be a whole number of seconds"),
                "{error}"
            );
        }
    }

    #[test]
    fn the_interval_text_puts_the_largest_unit_first_and_writes_no_zero_part() {
        let texts = [
            (1, "PT1S"),
            (30, "PT30S"),
            (60, "PT1M"),
            (90, "PT1M30S"),
            (5_400, "PT1H30M"),
            (SECONDS_PER_DAY, "P1D"),
            (SECONDS_PER_DAY + 7_200, "P1DT2H"),
            (SECONDS_PER_DAY + 1, "P1DT1S"),
            (365 * SECONDS_PER_DAY, "P365D"),
            (730 * SECONDS_PER_DAY, "P730D"),
            (0, "PT0S"),
        ];
        for (seconds, text) in texts {
            assert_eq!(interval_text(Duration::from_secs(seconds)), text);
        }
        assert_eq!(interval_text(Duration::from_millis(1_500)), "PT1.5S");
        assert_eq!(interval_text(Duration::from_nanos(1)), "PT0.000000001S");
    }

    #[test]
    fn the_interval_text_reads_back_to_its_length() {
        for seconds in [
            1,
            59,
            61,
            3_599,
            3_661,
            90_061,
            365 * SECONDS_PER_DAY,
            730 * SECONDS_PER_DAY,
        ] {
            let every = Duration::from_secs(seconds);
            assert_eq!(parse_interval_text(&interval_text(every)), Ok(every));
        }
    }

    #[test]
    fn an_interval_text_in_another_split_reads_to_the_same_length() {
        for text in ["PT90S", "PT1M30S", "PT0H1M30S", "P0DT90S"] {
            assert_eq!(
                parse_interval_text(text),
                Ok(Duration::from_secs(90)),
                "{text}"
            );
        }
        assert_eq!(
            parse_interval_text("PT0S"),
            Ok(Duration::ZERO),
            "the parser checks the form; validate refuses zero"
        );
    }

    #[test]
    fn an_interval_text_outside_the_form_is_refused_with_its_cause() {
        let refused = |text: &str| parse_interval_text(text).unwrap_err();
        for text in ["", "P", "PT"] {
            assert_eq!(
                refused(text),
                IntervalTextRefused::NoPart {
                    text: text.to_owned()
                }
            );
        }
        for text in ["-PT5S", "+PT5S", "P-1D", "PT+5S"] {
            assert_eq!(
                refused(text),
                IntervalTextRefused::Sign {
                    text: text.to_owned()
                }
            );
        }
        for text in ["PT1.5S", "PT1,5S", "P1.5D"] {
            assert_eq!(
                refused(text),
                IntervalTextRefused::Fraction {
                    text: text.to_owned()
                }
            );
        }
        for (text, unit) in [("P1Y", 'Y'), ("P1M", 'M'), ("P2W", 'W'), ("PT1Y", 'Y')] {
            assert_eq!(
                refused(text),
                IntervalTextRefused::UnitNotTaken {
                    text: text.to_owned(),
                    unit,
                }
            );
        }
        assert_eq!(
            refused("PT1234567890S"),
            IntervalTextRefused::PartTooLong {
                text: "PT1234567890S".to_owned()
            }
        );
        for text in [
            "30", "pt30s", "PT30", "PTS", "PT1S1H", "PT1H1H", "P1DT", "P1DT1D", "PT1HT2M", " PT1S",
            "PT1S ",
        ] {
            assert_eq!(
                refused(text),
                IntervalTextRefused::NotDurationText {
                    text: text.to_owned()
                },
                "{text}"
            );
        }
    }

    #[test]
    fn a_refusal_of_an_interval_text_names_the_field_and_the_text() {
        let error = parse_interval_text("P1Y").unwrap_err().to_string();
        assert_eq!(
            error,
            "IntervalSchedule every 'P1Y' has the unit 'Y': give days (D), hours (H), minutes \
             (M) and seconds (S) only"
        );
    }

    #[test]
    fn an_interval_is_one_member_of_its_text() {
        let pattern = SchedulePattern::Interval(every_seconds(90));
        let json = serde_json::to_string(&pattern).unwrap();
        assert_eq!(json, r#"{"kind":"interval","every":"PT1M30S"}"#);
        let back: SchedulePattern = serde_json::from_str(&json).unwrap();
        assert!(matches!(
            back,
            SchedulePattern::Interval(IntervalSchedule { every }) if every == Duration::from_secs(90)
        ));
    }

    /// The four parts of the 0.8 text and a text that names no part are
    /// refused as unknown members or as no text: no old form reads.
    #[test]
    fn an_interval_in_the_four_parts_is_refused() {
        for text in [
            r#"{"kind":"interval","seconds":30}"#,
            r#"{"kind":"interval","every":"PT30S","minutes":null}"#,
            r#"{"kind":"interval"}"#,
            r#"{"kind":"interval","every":30}"#,
        ] {
            let refused = serde_json::from_str::<SchedulePattern>(text);
            assert!(refused.is_err(), "{text}");
        }
        let error = serde_json::from_str::<SchedulePattern>(r#"{"kind":"interval","every":"P1Y"}"#)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("IntervalSchedule every 'P1Y' has the unit 'Y'"),
            "{error}"
        );
    }

    /// The pattern names its kind in `kind`; a text with the 0.8 tag `type`
    /// is refused, for every pattern kind.
    #[test]
    fn a_pattern_with_the_tag_type_is_refused() {
        for text in [
            r#"{"type":"interval","every":"PT30S"}"#,
            r#"{"type":"hourly","minute":15,"second":0}"#,
            r#"{"type":"daily","time":"09:00:00"}"#,
        ] {
            let error = serde_json::from_str::<SchedulePattern>(text)
                .unwrap_err()
                .to_string();
            assert!(error.contains("missing field `kind`"), "{text}: {error}");
        }
    }

    #[test]
    fn weekly_validate_no_duplicates() {
        let schedule = WeeklySchedule {
            weekdays: vec![Weekday::Monday, Weekday::Friday],
            time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
        };
        assert!(schedule.validate().is_ok());
    }

    #[test]
    fn weekly_validate_rejects_duplicates() {
        let schedule = WeeklySchedule {
            weekdays: vec![Weekday::Monday, Weekday::Monday],
            time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
        };
        let err = schedule.validate().unwrap_err();
        assert!(err.contains("duplicate"));
    }

    /// Python refuses a `time` with microseconds at config; the core refuses
    /// a time of day with any fraction of a second, and a leap second, in
    /// each pattern that has a time.
    #[test]
    fn a_time_of_day_with_a_fraction_of_a_second_is_refused() {
        let fractions = [
            NaiveTime::from_hms_micro_opt(9, 0, 0, 500).unwrap(),
            NaiveTime::from_hms_nano_opt(9, 0, 0, 1).unwrap(),
            NaiveTime::from_hms_milli_opt(23, 59, 59, 1_500).unwrap(),
        ];
        for time in fractions {
            let patterns = [
                (
                    "DailySchedule",
                    SchedulePattern::Daily(DailySchedule { time }),
                ),
                (
                    "WeeklySchedule",
                    SchedulePattern::Weekly(WeeklySchedule {
                        weekdays: vec![Weekday::Monday],
                        time,
                    }),
                ),
                (
                    "MonthlySchedule",
                    SchedulePattern::Monthly(MonthlySchedule {
                        day_of_month: 1,
                        time,
                    }),
                ),
            ];
            for (name, pattern) in patterns {
                let error = pattern.validate().unwrap_err();
                assert!(
                    error.starts_with(&format!("{name} time must be a whole second")),
                    "{error}"
                );
                assert!(error.contains("schedules fire at whole seconds"), "{error}");
            }
        }
    }

    #[test]
    fn a_time_of_day_in_whole_seconds_is_valid() {
        let time = NaiveTime::from_hms_opt(23, 59, 59).unwrap();
        assert!(SchedulePattern::Daily(DailySchedule { time })
            .validate()
            .is_ok());
        assert!(SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 31,
            time
        })
        .validate()
        .is_ok());
    }

    #[test]
    fn weekly_validate_rejects_empty() {
        let schedule = WeeklySchedule {
            weekdays: vec![],
            time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
        };
        assert!(schedule.validate().is_err());
    }

    #[test]
    fn schedule_config_validate_unique_names() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![
                TaskSchedule {
                    name: "job-a".to_owned(),
                    task_name: "my_task".to_owned(),
                    pattern: SchedulePattern::Interval(IntervalSchedule {
                        every: Duration::from_secs(30),
                    }),
                    input: None,
                    queue: None,
                    enabled: true,
                    timezone: "UTC".to_owned(),
                    catch_up_missed: false,
                    max_catch_up_runs: 100,
                },
                TaskSchedule {
                    name: "job-b".to_owned(),
                    task_name: "my_task".to_owned(),
                    pattern: SchedulePattern::Interval(IntervalSchedule {
                        every: Duration::from_secs(60),
                    }),
                    input: None,
                    queue: None,
                    enabled: true,
                    timezone: "UTC".to_owned(),
                    catch_up_missed: false,
                    max_catch_up_runs: 100,
                },
            ],
            check_interval_seconds: 1,
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn schedule_config_validate_rejects_duplicate_names() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![
                TaskSchedule {
                    name: "same-name".to_owned(),
                    task_name: "task_a".to_owned(),
                    pattern: SchedulePattern::Interval(IntervalSchedule {
                        every: Duration::from_secs(30),
                    }),
                    input: None,
                    queue: None,
                    enabled: true,
                    timezone: "UTC".to_owned(),
                    catch_up_missed: false,
                    max_catch_up_runs: 100,
                },
                TaskSchedule {
                    name: "same-name".to_owned(),
                    task_name: "task_b".to_owned(),
                    pattern: SchedulePattern::Interval(IntervalSchedule {
                        every: Duration::from_secs(60),
                    }),
                    input: None,
                    queue: None,
                    enabled: true,
                    timezone: "UTC".to_owned(),
                    catch_up_missed: false,
                    max_catch_up_runs: 100,
                },
            ],
            check_interval_seconds: 1,
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("duplicate schedule name"));
        assert!(err.contains("same-name"));
    }

    #[test]
    fn schedule_config_validate_propagates_pattern_errors() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![TaskSchedule {
                name: "bad-schedule".to_owned(),
                task_name: "task_a".to_owned(),
                pattern: SchedulePattern::Weekly(WeeklySchedule {
                    weekdays: vec![Weekday::Monday, Weekday::Monday],
                    time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
                }),
                input: None,
                queue: None,
                enabled: true,
                timezone: "UTC".to_owned(),
                catch_up_missed: false,
                max_catch_up_runs: 100,
            }],
            check_interval_seconds: 1,
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn schedule_pattern_tagged_serde() {
        let pattern = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(30),
        });
        let json = serde_json::to_string(&pattern).unwrap();
        assert!(json.contains("\"kind\":\"interval\""));
        let back: SchedulePattern = serde_json::from_str(&json).unwrap();
        assert!(matches!(back, SchedulePattern::Interval(_)));
    }

    // --- HourlySchedule validation tests ---

    #[test]
    fn hourly_validate_ok() {
        let schedule = HourlySchedule {
            minute: 30,
            second: 0,
        };
        assert!(schedule.validate().is_ok());
    }

    #[test]
    fn hourly_validate_minute_59_ok() {
        let schedule = HourlySchedule {
            minute: 59,
            second: 59,
        };
        assert!(schedule.validate().is_ok());
    }

    #[test]
    fn hourly_validate_minute_0_ok() {
        let schedule = HourlySchedule {
            minute: 0,
            second: 0,
        };
        assert!(schedule.validate().is_ok());
    }

    #[test]
    fn hourly_validate_minute_over_59_rejected() {
        let schedule = HourlySchedule {
            minute: 60,
            second: 0,
        };
        let err = schedule.validate().unwrap_err();
        assert!(err.contains("minute"));
        assert!(err.contains("60"));
    }

    #[test]
    fn hourly_validate_second_over_59_rejected() {
        let schedule = HourlySchedule {
            minute: 0,
            second: 60,
        };
        let err = schedule.validate().unwrap_err();
        assert!(err.contains("second"));
        assert!(err.contains("60"));
    }

    // --- MonthlySchedule validation tests ---

    #[test]
    fn monthly_validate_ok() {
        let schedule = MonthlySchedule {
            day_of_month: 15,
            time: NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
        };
        assert!(schedule.validate().is_ok());
    }

    #[test]
    fn monthly_validate_day_1_ok() {
        let schedule = MonthlySchedule {
            day_of_month: 1,
            time: NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        };
        assert!(schedule.validate().is_ok());
    }

    #[test]
    fn monthly_validate_day_31_ok() {
        let schedule = MonthlySchedule {
            day_of_month: 31,
            time: NaiveTime::from_hms_opt(23, 59, 59).unwrap(),
        };
        assert!(schedule.validate().is_ok());
    }

    #[test]
    fn monthly_validate_day_0_rejected() {
        let schedule = MonthlySchedule {
            day_of_month: 0,
            time: NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
        };
        let err = schedule.validate().unwrap_err();
        assert!(err.contains("day"));
        assert!(err.contains("0"));
    }

    #[test]
    fn monthly_validate_day_32_rejected() {
        let schedule = MonthlySchedule {
            day_of_month: 32,
            time: NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
        };
        let err = schedule.validate().unwrap_err();
        assert!(err.contains("day"));
        assert!(err.contains("32"));
    }

    // --- ScheduleConfig.check_interval_seconds validation tests ---

    #[test]
    fn schedule_config_check_interval_zero_rejected() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![],
            check_interval_seconds: 0,
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("check_interval_seconds"));
    }

    #[test]
    fn schedule_config_check_interval_61_rejected() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![],
            check_interval_seconds: 61,
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("check_interval_seconds"));
    }

    #[test]
    fn schedule_config_check_interval_1_ok() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![],
            check_interval_seconds: 1,
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn schedule_config_check_interval_60_ok() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![],
            check_interval_seconds: 60,
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn schedule_config_default_matches_serde_defaults() {
        let config = ScheduleConfig::default();
        assert!(config.enabled);
        assert!(config.schedules.is_empty());
        assert_eq!(config.check_interval_seconds, 1);
    }

    #[test]
    fn schedule_config_new_uses_defaults() {
        let config = ScheduleConfig::new(vec![]);
        assert!(config.enabled);
        assert!(config.schedules.is_empty());
        assert_eq!(config.check_interval_seconds, 1);
    }

    #[test]
    fn schedule_config_validate_propagates_hourly_errors() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![TaskSchedule {
                name: "bad-hourly".to_owned(),
                task_name: "task_a".to_owned(),
                pattern: SchedulePattern::Hourly(HourlySchedule {
                    minute: 60,
                    second: 0,
                }),
                input: None,
                queue: None,
                enabled: true,
                timezone: "UTC".to_owned(),
                catch_up_missed: false,
                max_catch_up_runs: 100,
            }],
            check_interval_seconds: 1,
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn schedule_config_validate_propagates_monthly_errors() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![TaskSchedule {
                name: "bad-monthly".to_owned(),
                task_name: "task_a".to_owned(),
                pattern: SchedulePattern::Monthly(MonthlySchedule {
                    day_of_month: 0,
                    time: NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
                }),
                input: None,
                queue: None,
                enabled: true,
                timezone: "UTC".to_owned(),
                catch_up_missed: false,
                max_catch_up_runs: 100,
            }],
            check_interval_seconds: 1,
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn schedule_config_rejects_invalid_timezone() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![TaskSchedule {
                name: "bad-tz".to_owned(),
                task_name: "task_a".to_owned(),
                pattern: SchedulePattern::Daily(DailySchedule {
                    time: NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
                }),
                input: None,
                queue: None,
                enabled: true,
                timezone: "Not/A_Timezone".to_owned(),
                catch_up_missed: false,
                max_catch_up_runs: 100,
            }],
            check_interval_seconds: 1,
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("invalid timezone"));
        assert!(err.contains("Not/A_Timezone"));
    }

    #[test]
    fn schedule_config_accepts_valid_timezone() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![TaskSchedule {
                name: "ny-schedule".to_owned(),
                task_name: "task_a".to_owned(),
                pattern: SchedulePattern::Daily(DailySchedule {
                    time: NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
                }),
                input: None,
                queue: None,
                enabled: true,
                timezone: "America/New_York".to_owned(),
                catch_up_missed: false,
                max_catch_up_runs: 100,
            }],
            check_interval_seconds: 1,
        };
        assert!(config.validate().is_ok());
    }

    // -- TaskSchedule defaults & construction (ported from Python test_schedule_models.py) --

    #[test]
    fn task_schedule_defaults() {
        let sched: TaskSchedule = serde_json::from_str(
            r#"{
                "name": "daily-task",
                "task_name": "my_task",
                "pattern": { "kind": "interval", "every": "PT30S" }
            }"#,
        )
        .unwrap();
        assert_eq!(sched.name, "daily-task");
        assert_eq!(sched.task_name, "my_task");
        assert!(sched.enabled);
        assert_eq!(sched.timezone, "UTC");
        assert!(!sched.catch_up_missed);
        assert_eq!(sched.max_catch_up_runs, 100);
        assert!(sched.queue.is_none());
        assert_eq!(sched.input, None);
    }

    #[test]
    fn the_schedule_defaults_are_the_exported_constants() {
        assert_eq!(DEFAULT_SCHEDULE_TIMEZONE, "UTC");
        assert_eq!(DEFAULT_MAX_CATCH_UP_RUNS, 100);
        assert_eq!(DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS, 1);
        assert_eq!(
            ScheduleConfig::default().check_interval_seconds,
            DEFAULT_SCHEDULE_CHECK_INTERVAL_SECONDS
        );
        let built = TaskSchedule::new(
            "daily-task",
            "my_task",
            SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(30),
            }),
        );
        assert_eq!(built.enabled, DEFAULT_SCHEDULE_ENABLED);
        assert!(built.enabled);
        assert_eq!(built.timezone, DEFAULT_SCHEDULE_TIMEZONE);
        assert_eq!(built.max_catch_up_runs, DEFAULT_MAX_CATCH_UP_RUNS);
    }

    #[test]
    fn task_schedule_new_populates_defaults() {
        let sched = TaskSchedule::new(
            "daily-task",
            "my_task",
            SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(30),
            }),
        );
        assert_eq!(sched.name, "daily-task");
        assert_eq!(sched.task_name, "my_task");
        assert!(sched.enabled);
        assert_eq!(sched.timezone, "UTC");
        assert!(!sched.catch_up_missed);
        assert_eq!(sched.max_catch_up_runs, 100);
        assert!(sched.queue.is_none());
        assert_eq!(sched.input, None);
    }

    #[test]
    fn task_schedule_builder_methods_override_defaults() {
        let sched = TaskSchedule::new(
            "full",
            "my_task",
            SchedulePattern::Hourly(HourlySchedule {
                minute: 15,
                second: 0,
            }),
        )
        .input(&BTreeMap::from([("key", "val")]))
        .expect("a map of texts writes as JSON")
        .queue("high")
        .enabled(false)
        .timezone("Europe/London")
        .catch_up_missed(true)
        .max_catch_up_runs(50);

        assert_eq!(sched.queue.as_deref(), Some("high"));
        assert!(!sched.enabled);
        assert_eq!(sched.timezone, "Europe/London");
        assert!(sched.catch_up_missed);
        assert_eq!(sched.max_catch_up_runs, 50);
        assert_eq!(
            sched.input.as_ref().map(JsonText::get),
            Some(r#"{"key":"val"}"#)
        );
    }

    #[test]
    fn removed_args_and_kwargs_keys_are_refused_by_name() {
        // The one `input` value replaced `args` and `kwargs`. A config that
        // still names either key fails closed when it is read, with the key
        // named, as every unknown schedule key is.
        for key in ["args", "kwargs"] {
            let mut raw = serde_json::json!({
                "name": "s",
                "task_name": "t",
                "pattern": { "kind": "interval", "every": "PT30S" },
            });
            raw[key] = serde_json::json!({"x": 1});
            let refused = serde_json::from_value::<TaskSchedule>(raw).unwrap_err();
            assert!(
                refused
                    .to_string()
                    .contains(&format!("unknown field `{key}`")),
                "{refused}"
            );
        }
    }

    #[test]
    fn task_schedule_all_fields() {
        let sched: TaskSchedule = serde_json::from_str(
            r#"{
                "name": "full",
                "task_name": "my_task",
                "pattern": { "kind": "hourly", "minute": 15 },
                "input": { "key": "val" },
                "queue": "high",
                "enabled": false,
                "timezone": "Europe/London",
                "catch_up_missed": true,
                "max_catch_up_runs": 50
            }"#,
        )
        .unwrap();
        assert_eq!(sched.name, "full");
        assert!(!sched.enabled);
        assert_eq!(sched.timezone, "Europe/London");
        assert!(sched.catch_up_missed);
        assert_eq!(sched.max_catch_up_runs, 50);
        assert_eq!(sched.queue.as_deref(), Some("high"));
        assert_eq!(
            sched.input.as_ref().map(JsonText::get),
            Some(r#"{"key":"val"}"#)
        );
    }

    /// The text of `u128::MAX`, outside the `i64` and `u64` range.
    const U128_MAX_TEXT: &str = "340282366920938463463374607431768211455";

    /// #1892: the builder writes the task's input with the strict writer,
    /// so `u128::MAX` keeps every digit and decodes to `u128::MAX`.
    #[test]
    fn an_input_of_u128_max_keeps_every_digit() {
        let pattern = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(30),
        });
        let built = TaskSchedule::new("wide", "my_task", pattern)
            .input(&BTreeMap::from([("n", u128::MAX)]))
            .expect("a map of an integer writes as JSON");
        let input = built.input.expect("the builder sets the input");
        assert_eq!(input.get(), format!(r#"{{"n":{U128_MAX_TEXT}}}"#));
        let decoded: BTreeMap<String, u128> = input.decode().expect("the text decodes");
        assert_eq!(decoded.get("n"), Some(&u128::MAX));
    }

    /// The limit of a config file: serde_json's untyped read gives an
    /// integer outside the `i64` and `u64` range as an `f64`, so the input
    /// holds the float. An input with such an integer is set with the
    /// builder. With serde_json's `arbitrary_precision`, serde_json gives the
    /// number in another form, so the case holds only without it.
    #[cfg(not(feature = "arbitrary-precision"))]
    #[test]
    fn a_config_integer_outside_i64_and_u64_reads_as_a_float() {
        let read: TaskSchedule = serde_json::from_str(&format!(
            r#"{{"name": "wide", "task_name": "my_task",
                "pattern": {{"kind": "interval", "every": "PT30S"}},
                "input": {{"n": {U128_MAX_TEXT}}}}}"#
        ))
        .expect("a schedule with a wide input reads");
        assert_eq!(
            read.input.as_ref().map(JsonText::get),
            Some(r#"{"n":3.402823669209385e+38}"#)
        );
    }

    /// A JSON config text gives the `input` member as its value: the read
    /// writes it with the strict writer, compact, in the member order of the
    /// text. An integer of the `i64` and `u64` range keeps every digit.
    #[test]
    fn a_json_schedule_input_reads_as_its_strict_json_text() {
        let config: ScheduleConfig = serde_json::from_str(
            r#"{"schedules": [{"name": "a", "task_name": "t",
                "pattern": {"kind": "interval", "every": "PT30S"},
                "input": {"region": "eu", "max": 18446744073709551615,
                          "min": -9223372036854775808,
                          "tags": ["a", null, true], "owner": {"id": 7}}}]}"#,
        )
        .expect("a schedule with input reads");
        assert_eq!(
            config.schedules[0].input.as_ref().map(JsonText::get),
            Some(
                r#"{"region":"eu","max":18446744073709551615,"min":-9223372036854775808,"tags":["a",null,true],"owner":{"id":7}}"#
            )
        );
    }

    /// A float, and an integer outside the `i64` and `u64` range, is a number in the
    /// stored text, with and without `arbitrary-precision`.
    #[test]
    fn a_json_schedule_input_with_floats_reads_as_numbers() {
        let config: ScheduleConfig = serde_json::from_str(
            r#"{"schedules": [{"name": "a", "task_name": "t",
                "pattern": {"kind": "interval", "every": "PT30S"},
                "input": {"rate": 1.5, "all": [0.25, -2.5], "wide": 36893488147419103232}}]}"#,
        )
        .expect("a schedule with input reads");
        assert_eq!(
            config.schedules[0].input.as_ref().map(JsonText::get),
            Some(r#"{"rate":1.5,"all":[0.25,-2.5],"wide":3.6893488147419103e+19}"#)
        );
    }

    /// A config input of `null` is a schedule without input, as no member.
    #[test]
    fn a_config_input_of_null_is_no_input() {
        let read: TaskSchedule = serde_json::from_str(
            r#"{"name": "s", "task_name": "t",
                "pattern": {"kind": "interval", "every": "PT30S"}, "input": null}"#,
        )
        .expect("a schedule with a null input reads");
        assert_eq!(read.input, None);
    }

    /// A TOML config text gives the `input` member as its value: the read
    /// writes it with the strict writer, the text that the builder writes
    /// for the same value. A TOML config without `input` reads with no input.
    #[test]
    fn a_toml_schedule_input_reads_as_its_json_text() {
        let without = one_schedule_toml(r#"{ kind = "interval", every = "PT30S" }"#);
        let config: ScheduleConfig =
            toml::from_str(&without).expect("a schedule without input reads");
        assert_eq!(config.schedules[0].input, None);

        let with = format!(
            "{without}input = {{ region = \"eu\", limit = -9223372036854775808, \
             ratio = 1e-5, dry_run = false }}\n"
        );
        let config: ScheduleConfig = toml::from_str(&with).expect("a schedule with input reads");
        let expected =
            r#"{"region":"eu","limit":-9223372036854775808,"ratio":1e-05,"dry_run":false}"#;
        assert_eq!(
            config.schedules[0].input.as_ref().map(JsonText::get),
            Some(expected)
        );
        #[derive(serde::Serialize)]
        struct ReportInput {
            region: &'static str,
            limit: i64,
            ratio: f64,
            dry_run: bool,
        }
        let built = JsonText::of(
            &ReportInput {
                region: "eu",
                limit: i64::MIN,
                ratio: 1e-5,
                dry_run: false,
            },
            TextRule::UserValue,
        )
        .expect("the same value writes as JSON");
        assert_eq!(built.get(), expected);
    }

    /// A nested TOML input (an array of arrays, an inline table, a
    /// sub-table) reads as one JSON text, members in the order of the file.
    #[test]
    fn a_nested_toml_schedule_input_reads_as_its_json_text() {
        let text = format!(
            "{}\n[schedules.input]\nmatrix = [[1, 2], [], [3]]\n\
             owner = {{ name = \"ops\", tags = [\"a\", \"b\"] }}\n\n\
             [schedules.input.window]\nhours = 2\n",
            one_schedule_toml(r#"{ kind = "interval", every = "PT30S" }"#)
        );
        let config: ScheduleConfig =
            toml::from_str(&text).expect("a schedule with a nested input reads");
        assert_eq!(
            config.schedules[0].input.as_ref().map(JsonText::get),
            Some(
                r#"{"matrix":[[1,2],[],[3]],"owner":{"name":"ops","tags":["a","b"]},"window":{"hours":2}}"#
            )
        );
    }

    /// A non-finite float has no JSON form: a TOML input with `nan` or
    /// `inf` is refused with the cause.
    #[test]
    fn a_non_finite_toml_input_float_is_refused() {
        let without = one_schedule_toml(r#"{ kind = "interval", every = "PT30S" }"#);
        for value in ["nan", "inf", "-inf"] {
            let refused =
                toml::from_str::<ScheduleConfig>(&format!("{without}input = {{ x = {value} }}\n"))
                    .expect_err("a non-finite float is refused");
            assert!(refused.to_string().contains("non-finite"), "{refused}");
        }
    }

    /// The config read bounds the nesting of an input at
    /// [`crate::core::codec::MAX_JSON_DEPTH`] levels, the bound of the strict
    /// read rule: an input of that many nested arrays reads, and one more
    /// level is refused. `serde_json::from_value` has no depth bound of its
    /// own, so the read reaches the bound.
    #[test]
    fn a_config_input_deeper_than_the_strict_read_bound_is_refused() {
        let schedule_with_depth = |depth: usize| {
            let mut input = serde_json::Value::Array(Vec::new());
            for _ in 1..depth {
                input = serde_json::Value::Array(vec![input]);
            }
            serde_json::json!({
                "name": "deep",
                "task_name": "t",
                "pattern": {"kind": "interval", "every": "PT30S"},
                "input": input,
            })
        };
        let limit = crate::core::codec::MAX_JSON_DEPTH;
        let read: TaskSchedule = serde_json::from_value(schedule_with_depth(limit))
            .expect("an input at the bound reads");
        let expected = format!("{}{}", "[".repeat(limit), "]".repeat(limit));
        assert_eq!(
            read.input.as_ref().map(JsonText::get),
            Some(expected.as_str())
        );
        let refused = serde_json::from_value::<TaskSchedule>(schedule_with_depth(limit + 1))
            .expect_err("one more level is refused");
        assert!(
            refused
                .to_string()
                .contains(&format!("nested deeper than {limit} levels")),
            "{refused}"
        );
    }

    /// The builder refuses an input that does not write as JSON, and one
    /// whose text breaks the strict read rule.
    #[test]
    fn an_input_that_does_not_write_as_strict_json_is_refused() {
        let schedule = || {
            TaskSchedule::new(
                "s",
                "t",
                SchedulePattern::Interval(IntervalSchedule {
                    every: Duration::from_secs(30),
                }),
            )
        };
        assert!(matches!(
            schedule().input(&f64::NAN),
            Err(JsonTextRefused::NotJsonNative(_))
        ));
        let mut deep = serde_json::json!(1);
        for _ in 0..=crate::core::codec::MAX_JSON_DEPTH {
            deep = serde_json::Value::Array(vec![deep]);
        }
        assert!(matches!(
            schedule().input(&deep),
            Err(JsonTextRefused::NotStrictJson(_))
        ));
    }

    #[test]
    fn task_schedule_serde_round_trip() {
        let sched = TaskSchedule {
            name: "rt".to_owned(),
            task_name: "t".to_owned(),
            pattern: SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(60),
            }),
            input: Some(JsonText::parse(r#"{"k":"v"}"#).expect("a strict JSON text")),
            queue: Some("q".to_owned()),
            enabled: true,
            timezone: "UTC".to_owned(),
            catch_up_missed: true,
            max_catch_up_runs: 10,
        };
        let json = serde_json::to_string(&sched).unwrap();
        let back: TaskSchedule = serde_json::from_str(&json).unwrap();
        assert_eq!(back.name, "rt");
        assert_eq!(back.input, sched.input);
        assert_eq!(back.max_catch_up_runs, 10);
        assert!(back.catch_up_missed);
    }

    // -- Weekday enum (ported from Python test_schedule_models.py) --

    #[test]
    fn weekday_all_seven_values() {
        let days = [
            Weekday::Monday,
            Weekday::Tuesday,
            Weekday::Wednesday,
            Weekday::Thursday,
            Weekday::Friday,
            Weekday::Saturday,
            Weekday::Sunday,
        ];
        assert_eq!(days.len(), 7);
        // All distinct
        let set: HashSet<Weekday> = days.iter().copied().collect();
        assert_eq!(set.len(), 7);
    }

    #[test]
    fn weekday_serde_snake_case() {
        let json = serde_json::to_string(&Weekday::Monday).unwrap();
        assert_eq!(json, r#""monday""#);
        let back: Weekday = serde_json::from_str(r#""friday""#).unwrap();
        assert_eq!(back, Weekday::Friday);
    }

    // -- ScheduleConfig defaults --

    #[test]
    fn schedule_config_defaults() {
        let config: ScheduleConfig = serde_json::from_str(r#"{}"#).unwrap();
        assert!(config.enabled);
        assert!(config.schedules.is_empty());
        assert_eq!(config.check_interval_seconds, 1);
    }

    // ----------------------------------------------------------------------
    // CronSchedule (ported from Python test_schedule_cron.py)
    // ----------------------------------------------------------------------

    fn num_values(values: Vec<i64>) -> CronNumericTerm {
        CronNumericTerm::Values { values }
    }

    // -- construction --

    #[test]
    fn cron_minimal_valid() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().is_ok());
    }

    #[test]
    fn cron_mixed_terms_in_one_field() {
        let cron = CronSchedule {
            minute: vec![
                num_values(vec![0, 30]),
                CronNumericTerm::Range {
                    start: 10,
                    end: 20,
                    step: 5,
                },
            ],
            hour: vec![CronNumericTerm::Step { step: 4 }],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().is_ok());
    }

    #[test]
    fn cron_enum_range_and_step() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![
                CronEnumTerm::EnumRange {
                    start: Month::March,
                    end: Month::September,
                    step: 2,
                },
                CronEnumTerm::EnumStep { step: 3 },
            ],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().is_ok());
    }

    // -- single-error domain validation --

    #[test]
    fn cron_minute_out_of_domain() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![60])],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        let err = cron.validate().unwrap_err();
        assert!(err.contains("minute"));
        assert!(err.contains("60"));
    }

    #[test]
    fn cron_hour_out_of_domain() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![num_values(vec![24])],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        let err = cron.validate().unwrap_err();
        assert!(err.contains("hour"));
        assert!(err.contains("24"));
    }

    #[test]
    fn cron_day_of_month_out_of_domain() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::ByMonthDay {
                day_of_month: vec![num_values(vec![32])],
            },
        };
        let err = cron.validate().unwrap_err();
        assert!(err.contains("day_of_month"));
        assert!(err.contains("32"));
    }

    #[test]
    fn cron_numeric_range_start_after_end() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Range {
                start: 30,
                end: 10,
                step: 1,
            }],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        let err = cron.validate().unwrap_err();
        assert!(err.contains("minute"));
        assert!(err.contains("exceeds end"));
    }

    #[test]
    fn cron_weekday_range_wraparound_rejected() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::ByWeekday {
                day_of_week: vec![CronEnumTerm::EnumRange {
                    start: Weekday::Friday,
                    end: Weekday::Monday,
                    step: 1,
                }],
            },
        };
        let err = cron.validate().unwrap_err();
        assert!(err.contains("day_of_week"));
        assert!(err.contains("wrap-around"));
    }

    #[test]
    fn cron_month_range_wraparound_rejected() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::EnumRange {
                start: Month::December,
                end: Month::January,
                step: 1,
            }],
            day: DaySelector::EveryDay,
        };
        let err = cron.validate().unwrap_err();
        assert!(err.contains("month"));
        assert!(err.contains("wrap-around"));
    }

    // -- step span --

    #[test]
    fn cron_minute_step_at_span_allowed() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Step { step: 59 }],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().is_ok());
    }

    #[test]
    fn cron_minute_step_over_span_rejected() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Step { step: 60 }],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().unwrap_err().contains("minute"));
    }

    #[test]
    fn cron_day_of_month_step_at_span_allowed() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::ByMonthDay {
                day_of_month: vec![CronNumericTerm::Step { step: 30 }],
            },
        };
        assert!(cron.validate().is_ok());
    }

    #[test]
    fn cron_day_of_month_step_over_span_rejected() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::ByMonthDay {
                day_of_month: vec![CronNumericTerm::Step { step: 31 }],
            },
        };
        assert!(cron.validate().unwrap_err().contains("day_of_month"));
    }

    #[test]
    fn cron_month_step_at_span_allowed() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::EnumStep { step: 11 }],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().is_ok());
    }

    #[test]
    fn cron_month_step_over_span_rejected() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::EnumStep { step: 12 }],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().unwrap_err().contains("month"));
    }

    // -- satisfiability --

    fn feb_only() -> Vec<CronEnumTerm<Month>> {
        vec![CronEnumTerm::EnumValues {
            values: vec![Month::February],
        }]
    }

    #[test]
    fn cron_february_30_rejected() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: feb_only(),
            day: DaySelector::ByMonthDay {
                day_of_month: vec![num_values(vec![30])],
            },
        };
        assert!(cron.validate().unwrap_err().contains("never fire"));
    }

    #[test]
    fn cron_february_29_allowed() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: feb_only(),
            day: DaySelector::ByMonthDay {
                day_of_month: vec![num_values(vec![29])],
            },
        };
        assert!(cron.validate().is_ok());
    }

    #[test]
    fn cron_april_31_rejected() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: vec![CronEnumTerm::EnumValues {
                values: vec![Month::April],
            }],
            day: DaySelector::ByMonthDay {
                day_of_month: vec![num_values(vec![31])],
            },
        };
        assert!(cron.validate().unwrap_err().contains("never fire"));
    }

    #[test]
    fn cron_either_day_impossible_dom_still_valid() {
        // EitherDay always fires via the weekday branch, so an impossible
        // day-of-month does not make it unsatisfiable.
        let cron = CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: feb_only(),
            day: DaySelector::EitherDay {
                day_of_month: vec![num_values(vec![30])],
                day_of_week: vec![CronEnumTerm::EnumValues {
                    values: vec![Weekday::Monday],
                }],
            },
        };
        assert!(cron.validate().is_ok());
    }

    #[test]
    fn cron_both_days_impossible_dom_rejected() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: feb_only(),
            day: DaySelector::BothDays {
                day_of_month: vec![num_values(vec![30])],
                day_of_week: vec![CronEnumTerm::EnumValues {
                    values: vec![Weekday::Monday],
                }],
            },
        };
        assert!(cron.validate().unwrap_err().contains("never fire"));
    }

    // -- empty fields & step zero --

    #[test]
    fn cron_empty_minute_rejected() {
        let cron = CronSchedule {
            minute: vec![],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().unwrap_err().contains("minute"));
    }

    #[test]
    fn cron_step_zero_rejected() {
        let cron = CronSchedule {
            minute: vec![CronNumericTerm::Step { step: 0 }],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        assert!(cron.validate().unwrap_err().contains("step"));
    }

    // -- serde --

    #[test]
    fn cron_serde_carries_discriminators() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![15])],
            hour: vec![CronNumericTerm::Step { step: 4 }],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        };
        let json = serde_json::to_string(&cron).unwrap();
        assert!(json.contains(r#""kind":"values""#));
        assert!(json.contains(r#""kind":"step""#));
        assert!(json.contains(r#""kind":"every""#));
        assert!(json.contains(r#""kind":"every_day""#));
    }

    #[test]
    fn cron_direct_round_trip() {
        let cron = CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![CronNumericTerm::Range {
                start: 8,
                end: 18,
                step: 2,
            }],
            month: vec![CronEnumTerm::EnumValues {
                values: vec![Month::June, Month::July],
            }],
            day: DaySelector::BothDays {
                day_of_month: vec![num_values(vec![1, 15])],
                day_of_week: vec![CronEnumTerm::EnumValues {
                    values: vec![Weekday::Monday],
                }],
            },
        };
        let json = serde_json::to_string(&cron).unwrap();
        let back: CronSchedule = serde_json::from_str(&json).unwrap();
        assert_eq!(cron, back);
    }

    #[test]
    fn cron_month_enum_serializes_as_string() {
        let json = serde_json::to_string(&Month::February).unwrap();
        assert_eq!(json, r#""february""#);
        let back: Month = serde_json::from_str(r#""december""#).unwrap();
        assert_eq!(back, Month::December);
    }

    #[test]
    fn cron_task_schedule_round_trip() {
        let sched = TaskSchedule::new(
            "cron-job",
            "my_task",
            SchedulePattern::Cron(CronSchedule {
                minute: vec![num_values(vec![0])],
                hour: vec![CronNumericTerm::Step { step: 6 }],
                month: vec![CronEnumTerm::Every],
                day: DaySelector::EveryDay,
            }),
        );
        let json = serde_json::to_string(&sched).unwrap();
        assert!(json.contains(r#""kind":"cron""#));
        let back: TaskSchedule = serde_json::from_str(&json).unwrap();
        assert!(matches!(back.pattern, SchedulePattern::Cron(_)));
    }

    #[test]
    fn cron_config_validate_propagates_errors() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![TaskSchedule {
                name: "bad-cron".to_owned(),
                task_name: "task_a".to_owned(),
                pattern: SchedulePattern::Cron(CronSchedule {
                    minute: vec![num_values(vec![99])],
                    hour: vec![CronNumericTerm::Every],
                    month: vec![CronEnumTerm::Every],
                    day: DaySelector::EveryDay,
                }),
                input: None,
                queue: None,
                enabled: true,
                timezone: "UTC".to_owned(),
                catch_up_missed: false,
                max_catch_up_runs: 100,
            }],
            check_interval_seconds: 1,
        };
        assert!(config.validate().is_err());
    }

    // -- Bounds and collected errors (Python test_schedule_models.py) --

    fn interval_schedule(name: &str) -> TaskSchedule {
        TaskSchedule::new(
            name,
            "my_task",
            SchedulePattern::Interval(IntervalSchedule {
                every: Duration::from_secs(10),
            }),
        )
    }

    #[test]
    fn max_catch_up_runs_validation() {
        for accepted in [
            MAX_CATCH_UP_RUNS_MIN,
            50_000,
            1_000_000,
            MAX_CATCH_UP_RUNS_MAX,
        ] {
            let config = ScheduleConfig::new(vec![
                interval_schedule("bounded").max_catch_up_runs(accepted)
            ]);
            assert!(
                config.errors().is_empty(),
                "{accepted}: {:?}",
                config.errors()
            );
        }
        for refused in [0, MAX_CATCH_UP_RUNS_MAX + 1] {
            let config =
                ScheduleConfig::new(vec![interval_schedule("bounded").max_catch_up_runs(refused)]);
            let errors = config.errors();
            assert_eq!(errors.len(), 1, "{refused}: {errors:?}");
            assert!(errors[0].contains("max_catch_up_runs"), "{}", errors[0]);
        }
    }

    /// Every schedule error is collected, not only the first (Python's
    /// `ValidationReport` collects the errors of the schedule section).
    #[test]
    fn errors_collects_every_schedule_error() {
        let config = ScheduleConfig {
            enabled: true,
            schedules: vec![
                interval_schedule("twice"),
                interval_schedule("twice"),
                interval_schedule("bad_tz").timezone("Not/A_Timezone"),
                interval_schedule("no_catch_up").max_catch_up_runs(0),
                TaskSchedule::new(
                    "zero_interval",
                    "my_task",
                    SchedulePattern::Interval(IntervalSchedule {
                        every: Duration::ZERO,
                    }),
                ),
            ],
            check_interval_seconds: 0,
        };
        let errors = config.errors();
        assert_eq!(errors.len(), 5, "{errors:?}");
        assert!(errors[0].contains("check_interval_seconds"));
        assert!(errors[1].contains("duplicate schedule name 'twice'"));
        assert!(errors[2].contains("invalid timezone 'Not/A_Timezone'"));
        assert!(errors[3].contains("schedule 'no_catch_up': max_catch_up_runs"));
        assert!(errors[4].contains("schedule 'zero_interval'"));
        assert_eq!(config.validate(), Err(errors[0].clone()));
    }

    /// Python `test_config_models_forbid_extra.py`: a misspelled key in a
    /// schedule config struct is refused, not dropped.
    #[test]
    fn unknown_keys_in_schedule_config_are_refused() {
        let refused = [
            r#"{"enabled": true, "check_intervals": 5}"#,
            r#"{"schedules": [{"name": "a", "task_name": "t",
                "pattern": {"kind": "interval", "every": "PT5S"}, "queue_name": "q"}]}"#,
            r#"{"schedules": [{"name": "a", "task_name": "t",
                "pattern": {"kind": "interval", "every": "PT5S", "seconds": 5}}]}"#,
            r#"{"schedules": [{"name": "a", "task_name": "t",
                "pattern": {"kind": "weekly", "weekdays": ["monday"], "time": "00:00:00",
                "days": ["monday"]}}]}"#,
            r#"{"schedules": [{"name": "a", "task_name": "t",
                "pattern": {"kind": "monthly", "day_of_month": 1, "time": "00:00:00", "day": 2}}]}"#,
            r#"{"schedules": [{"name": "a", "task_name": "t",
                "pattern": {"kind": "cron", "minute": [{"kind": "step", "step": 5, "steps": 1}],
                "hour": [{"kind": "every"}], "month": [{"kind": "every"}],
                "day": {"kind": "every_day"}}}]}"#,
        ];
        for json in refused {
            let error = serde_json::from_str::<ScheduleConfig>(json)
                .expect_err("an unknown key must be refused");
            assert!(
                error.to_string().contains("unknown field"),
                "{json}: {error}"
            );
        }

        let accepted = r#"{"schedules": [{"name": "a", "task_name": "t",
            "pattern": {"kind": "cron", "minute": [{"kind": "step", "step": 5}],
            "hour": [{"kind": "every"}], "month": [{"kind": "every"}],
            "day": {"kind": "every_day"}}}]}"#;
        let config = serde_json::from_str::<ScheduleConfig>(accepted).expect("known keys only");
        assert_eq!(config.schedules.len(), 1);
    }

    /// The schedule config of one schedule with the TOML `pattern`.
    fn one_schedule_toml(pattern: &str) -> String {
        format!("[[schedules]]\nname = \"a\"\ntask_name = \"t\"\npattern = {pattern}\n")
    }

    /// A TOML cron pattern with `minute`, every hour, `month` and `day`.
    fn cron_toml(minute: &str, month: &str, day: &str) -> String {
        format!(
            "{{ kind = \"cron\", minute = [{minute}], hour = [{{ kind = \"every\" }}], \
             month = [{month}], day = {day} }}"
        )
    }

    /// Python `test_config_models_forbid_extra.py` for the schedule models:
    /// each variant of each tagged schedule enum ([`SchedulePattern`],
    /// [`CronNumericTerm`], [`CronEnumTerm`], [`DaySelector`]) refuses a
    /// member that it does not declare, and the error names the member. The
    /// unit variants `every` and `every_day` refuse it too, as Python's
    /// `CronEvery` and `EveryDay` do. The config is read from TOML, as
    /// `perennial web <CONFIG>` reads it, and it loads without the member.
    /// [`CronEnumTerm`] is generic over the month and the weekday; the rows
    /// use the month.
    #[test]
    fn every_variant_of_the_tagged_schedule_enums_refuses_an_unknown_member() {
        let every = r#"{ kind = "every" }"#;
        let every_day = r#"{ kind = "every_day" }"#;
        let both_lists =
            r#"day_of_month = [{ kind = "every" }], day_of_week = [{ kind = "every" }]"#;
        // Each pattern holds `EXTRA` before the closing brace of the table
        // of one variant; the row's key goes there.
        let rows: Vec<(&str, String)> = vec![
            (
                "extra_interval",
                r#"{ kind = "interval", every = "PT5S" EXTRA}"#.to_owned(),
            ),
            (
                "extra_hourly",
                r#"{ kind = "hourly", minute = 0 EXTRA}"#.to_owned(),
            ),
            (
                "extra_daily",
                r#"{ kind = "daily", time = "09:00:00" EXTRA}"#.to_owned(),
            ),
            (
                "extra_weekly",
                r#"{ kind = "weekly", weekdays = ["monday"], time = "09:00:00" EXTRA}"#.to_owned(),
            ),
            (
                "extra_monthly",
                r#"{ kind = "monthly", day_of_month = 1, time = "09:00:00" EXTRA}"#.to_owned(),
            ),
            (
                "extra_cron",
                format!(
                    "{{ kind = \"cron\", minute = [{every}], hour = [{every}], \
                     month = [{every}], day = {every_day} EXTRA}}"
                ),
            ),
            (
                "extra_every",
                cron_toml(r#"{ kind = "every" EXTRA}"#, every, every_day),
            ),
            (
                "extra_step",
                cron_toml(r#"{ kind = "step", step = 5 EXTRA}"#, every, every_day),
            ),
            (
                "extra_values",
                cron_toml(
                    r#"{ kind = "values", values = [0] EXTRA}"#,
                    every,
                    every_day,
                ),
            ),
            (
                "extra_range",
                cron_toml(
                    r#"{ kind = "range", start = 0, end = 5 EXTRA}"#,
                    every,
                    every_day,
                ),
            ),
            (
                "extra_enum_every",
                cron_toml(every, r#"{ kind = "every" EXTRA}"#, every_day),
            ),
            (
                "extra_enum_values",
                cron_toml(
                    every,
                    r#"{ kind = "enum_values", values = ["january"] EXTRA}"#,
                    every_day,
                ),
            ),
            (
                "extra_enum_range",
                cron_toml(
                    every,
                    r#"{ kind = "enum_range", start = "january", end = "march" EXTRA}"#,
                    every_day,
                ),
            ),
            (
                "extra_enum_step",
                cron_toml(every, r#"{ kind = "enum_step", step = 2 EXTRA}"#, every_day),
            ),
            (
                "extra_every_day",
                cron_toml(every, every, r#"{ kind = "every_day" EXTRA}"#),
            ),
            (
                "extra_by_month_day",
                cron_toml(
                    every,
                    every,
                    r#"{ kind = "by_month_day", day_of_month = [{ kind = "every" }] EXTRA}"#,
                ),
            ),
            (
                "extra_by_weekday",
                cron_toml(
                    every,
                    every,
                    r#"{ kind = "by_weekday", day_of_week = [{ kind = "every" }] EXTRA}"#,
                ),
            ),
            (
                "extra_either_day",
                cron_toml(
                    every,
                    every,
                    &format!("{{ kind = \"either_day\", {both_lists} EXTRA}}"),
                ),
            ),
            (
                "extra_both_days",
                cron_toml(
                    every,
                    every,
                    &format!("{{ kind = \"both_days\", {both_lists} EXTRA}}"),
                ),
            ),
        ];
        for (key, pattern) in rows {
            let accepted = one_schedule_toml(&pattern.replace("EXTRA", ""));
            let _config: ScheduleConfig = toml::from_str(&accepted).unwrap_or_else(|error| {
                panic!("{key}: the pattern without the member must load: {error}")
            });
            let refused = one_schedule_toml(&pattern.replace("EXTRA", &format!(", {key} = 1")));
            let error = toml::from_str::<ScheduleConfig>(&refused)
                .expect_err("an unknown member must be refused");
            let unknown_field = format!("unknown field `{key}`");
            assert!(error.to_string().contains(&unknown_field), "{key}: {error}");
        }
    }
}
