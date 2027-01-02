use chrono::{DateTime, Datelike, NaiveDate, NaiveTime, TimeZone, Timelike, Utc};
use chrono_tz::Tz;

use crate::catalog::InvalidCallCode;
use crate::check_words::problem_code::CheckProblemCode;
use crate::core::config::schedule::{parse_interval_text, IntervalTextRefused};
use crate::core::config::schedule::{
    signed_domain, CRON_DAY_OF_MONTH, CRON_HOUR, CRON_MINUTE, CRON_MONTH_FIRST, CRON_MONTH_LAST,
    CRON_WEEKDAY_FIRST, CRON_WEEKDAY_LAST,
};
use crate::core::config::{
    CronEnumTerm, CronNumericTerm, CronOrdinal, CronSchedule, DailySchedule, DaySelector,
    HourlySchedule, IntervalSchedule, Month, MonthlySchedule, SchedulePattern, Weekday,
    WeeklySchedule,
};
use crate::core::defaults::{DEFINITION_NAME_MAX_BYTES, FIRE_TIMES_READ_MAXIMUM};
use crate::manifest_schema::IntBound;

/// Maximum UTF-8 byte length of a five-field cron expression, as a program
/// writes it.
pub const CRON_EXPRESSION_MAX_BYTES: usize = DEFINITION_NAME_MAX_BYTES;

/// Maximum UTF-8 byte length of the stored form of a pattern, its JSON text
/// (the CHECK of `perennial_schedule_definitions.pattern`).
///
/// The stored form of each cron expression of [`CRON_EXPRESSION_MAX_BYTES`]
/// bytes fits: the longest term for its size is a weekday range such as `3-3,`,
/// four bytes with a stored form of 70 bytes, so the longest stored form has
/// less than 5,000 bytes.
pub const STORED_PATTERN_MAX_BYTES: usize = 8_192;

/// Maximum UTF-8 byte length of stored `perennial_schedule_definitions.time_zone`.
pub const SCHEDULE_TIMEZONE_MAX_BYTES: usize = 64;

/// Invalid IANA timezone name error returned by non-panicking schedule calculators.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid IANA timezone name {timezone:?}")]
pub struct InvalidTimezone {
    pub timezone: String,
}

/// Refusal parsing or formatting a stored schedule pattern string.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchedulePatternTextError {
    /// A cron expression above [`CRON_EXPRESSION_MAX_BYTES`], a JSON text above
    /// [`STORED_PATTERN_MAX_BYTES`], or an empty text.
    #[error("schedule pattern text must be 1..={maximum} UTF-8 bytes, got {actual_bytes}")]
    LengthOutOfRange { actual_bytes: usize, maximum: usize },
    /// A five-field cron expression that has no cron form: a wrong number of
    /// fields, an empty term, or a term that is not a number, a range or a
    /// step. A number outside its range is [`Self::Invalid`].
    #[error("invalid schedule pattern: {reason}")]
    CronMalformed { reason: String },
    /// An interval with a part below a second.
    #[error("invalid schedule pattern: {reason}")]
    IntervalNotWholeSeconds { reason: String },
    /// Another broken rule of the pattern (a number outside its range, an
    /// empty weekday list, a text that is no pattern).
    #[error("invalid schedule pattern: {reason}")]
    Invalid { reason: String },
}

impl SchedulePatternTextError {
    pub const fn invalid_call_code(&self) -> InvalidCallCode {
        match self {
            Self::LengthOutOfRange { .. } => InvalidCallCode::TextSizeOutOfRange,
            Self::CronMalformed { .. }
            | Self::IntervalNotWholeSeconds { .. }
            | Self::Invalid { .. } => InvalidCallCode::TextFormMalformed,
        }
    }

    /// The check code of this refusal. Pure.
    pub const fn check_code(&self) -> CheckProblemCode {
        match self {
            Self::LengthOutOfRange { .. } | Self::Invalid { .. } => {
                CheckProblemCode::ValueOutOfBound
            }
            Self::CronMalformed { .. } => CheckProblemCode::CronExpressionMalformed,
            Self::IntervalNotWholeSeconds { .. } => CheckProblemCode::DurationNotWholeSeconds,
        }
    }
}

/// The refusal of a pattern that parsed and broke a rule: an interval with a
/// part below a second is [`SchedulePatternTextError::IntervalNotWholeSeconds`].
fn broken_rule_of(pattern: &SchedulePattern, reason: String) -> SchedulePatternTextError {
    match pattern {
        SchedulePattern::Interval(interval) if interval.every.subsec_nanos() != 0 => {
            SchedulePatternTextError::IntervalNotWholeSeconds { reason }
        }
        SchedulePattern::Interval(_)
        | SchedulePattern::Hourly(_)
        | SchedulePattern::Daily(_)
        | SchedulePattern::Weekly(_)
        | SchedulePattern::Monthly(_)
        | SchedulePattern::Cron(_) => SchedulePatternTextError::Invalid { reason },
    }
}

/// The two members of an interval pattern text that decide its refusal; any
/// other member is ignored.
#[derive(serde::Deserialize)]
struct IntervalPatternProbe {
    kind: String,
    every: String,
}

/// The refusal of a pattern text in the JSON form that did not parse: an
/// interval whose `every` text has a fraction is
/// [`SchedulePatternTextError::IntervalNotWholeSeconds`].
fn refusal_of_json_text(text: &str, parse_error: &serde_json::Error) -> SchedulePatternTextError {
    let fraction = serde_json::from_str::<IntervalPatternProbe>(text)
        .ok()
        .filter(|probe| probe.kind == "interval")
        .and_then(|probe| parse_interval_text(&probe.every).err())
        .filter(|refused| matches!(refused, IntervalTextRefused::Fraction { .. }));
    match fraction {
        Some(refused) => SchedulePatternTextError::IntervalNotWholeSeconds {
            reason: refused.to_string(),
        },
        None => SchedulePatternTextError::Invalid {
            reason: parse_error.to_string(),
        },
    }
}

/// Refusal computing preview fire times via [`fire_times_between`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FireTimesError {
    #[error("invalid schedule pattern: {reason}")]
    InvalidPattern { reason: String },
    #[error(transparent)]
    InvalidTimezone(#[from] InvalidTimezone),
    #[error("fire_times end {end} must be >= start {start}")]
    EndBeforeStart {
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    },
    #[error("fire_times limit {limit} must be between 1 and {FIRE_TIMES_READ_MAXIMUM}")]
    LimitOutOfRange { limit: usize },
    #[error("the interval fire times from the anchor {anchor} to {start} do not fit a time")]
    AnchorOutOfRange {
        anchor: DateTime<Utc>,
        start: DateTime<Utc>,
    },
}

impl FireTimesError {
    pub const fn invalid_call_code(&self) -> InvalidCallCode {
        match self {
            Self::InvalidPattern { .. } => InvalidCallCode::TextFormMalformed,
            Self::InvalidTimezone(_) => InvalidCallCode::TimeZoneMissing,
            Self::EndBeforeStart { .. } => InvalidCallCode::WindowEndsBeforeStart,
            Self::LimitOutOfRange { .. } => InvalidCallCode::CountOutOfRange,
            Self::AnchorOutOfRange { .. } => InvalidCallCode::DurationOutOfRange,
        }
    }
}

/// Planned catch-up and slot-fire batch for an active schedule tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueSlotsPlan {
    /// Fire times skipped in this pass (beyond `catch_up`).
    pub skipped: i32,
    /// Ordered oldest-first slots to fire in this transaction (`<= max_batch`).
    pub slots_to_fire: Vec<DateTime<Utc>>,
    /// Next `perennial_schedule_state.next_fire_at` to persist after this batch.
    pub next_fire_at: DateTime<Utc>,
}

/// Validate an IANA timezone name (`1..=64` UTF-8 bytes and known to `chrono_tz`).
pub fn parse_timezone(timezone: &str) -> Result<Tz, InvalidTimezone> {
    if timezone.is_empty() || timezone.len() > SCHEDULE_TIMEZONE_MAX_BYTES {
        return Err(InvalidTimezone {
            timezone: timezone.to_owned(),
        });
    }
    timezone.parse::<Tz>().map_err(|_| InvalidTimezone {
        timezone: timezone.to_owned(),
    })
}

/// Serialize a validated [`SchedulePattern`] to its compact canonical JSON text
/// (at most [`STORED_PATTERN_MAX_BYTES`]) for
/// `perennial_schedule_definitions.pattern`.
pub fn canonical_pattern_text(
    pattern: &SchedulePattern,
) -> Result<String, SchedulePatternTextError> {
    pattern
        .validate()
        .map_err(|reason| broken_rule_of(pattern, reason))?;
    let text = serde_json::to_string(pattern).map_err(|err| SchedulePatternTextError::Invalid {
        reason: err.to_string(),
    })?;
    pattern_length_in_bound(&text, STORED_PATTERN_MAX_BYTES)?;
    Ok(text)
}

/// Checks that `text` has 1 to `maximum` bytes. Pure.
fn pattern_length_in_bound(text: &str, maximum: usize) -> Result<(), SchedulePatternTextError> {
    match text.is_empty() || text.len() > maximum {
        true => Err(SchedulePatternTextError::LengthOutOfRange {
            actual_bytes: text.len(),
            maximum,
        }),
        false => Ok(()),
    }
}

/// Parse a schedule pattern from either canonical JSON (`{"kind":...}`) or
/// standard 5-field crontab text (`min hour dom month dow`) and validate it.
/// The JSON text has the bound of the stored form, the crontab text the bound
/// of an expression.
pub fn parse_schedule_pattern(text: &str) -> Result<SchedulePattern, SchedulePatternTextError> {
    let trimmed = text.trim();
    let pattern = if trimmed.starts_with('{') {
        pattern_length_in_bound(text, STORED_PATTERN_MAX_BYTES)?;
        serde_json::from_str::<SchedulePattern>(trimmed)
            .map_err(|err| refusal_of_json_text(trimmed, &err))?
    } else {
        pattern_length_in_bound(text, CRON_EXPRESSION_MAX_BYTES)?;
        SchedulePattern::Cron(parse_five_field_cron(trimmed).map_err(cron_malformed)?)
    };
    pattern
        .validate()
        .map_err(|reason| broken_rule_of(&pattern, reason))?;
    Ok(pattern)
}

/// Moves the refusal of the cron parser to the cron variant.
fn cron_malformed(refusal: SchedulePatternTextError) -> SchedulePatternTextError {
    match refusal {
        SchedulePatternTextError::Invalid { reason } => {
            SchedulePatternTextError::CronMalformed { reason }
        }
        other @ (SchedulePatternTextError::LengthOutOfRange { .. }
        | SchedulePatternTextError::CronMalformed { .. }
        | SchedulePatternTextError::IntervalNotWholeSeconds { .. }) => other,
    }
}

fn parse_five_field_cron(expr: &str) -> Result<CronSchedule, SchedulePatternTextError> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(SchedulePatternTextError::Invalid {
            reason: format!(
                "expected 5 whitespace-separated cron fields, got {}",
                fields.len()
            ),
        });
    }
    let minute = parse_cron_numeric_list(fields[0], "minute")?;
    let hour = parse_cron_numeric_list(fields[1], "hour")?;
    let dom_wild = fields[2] == "*";
    let dow_wild = fields[4] == "*";
    let month = parse_cron_month_list(fields[3])?;
    let day = match (dom_wild, dow_wild) {
        (true, true) => DaySelector::EveryDay,
        (false, true) => DaySelector::ByMonthDay {
            day_of_month: parse_cron_numeric_list(fields[2], "day_of_month")?,
        },
        (true, false) => DaySelector::ByWeekday {
            day_of_week: parse_cron_weekday_list(fields[4])?,
        },
        (false, false) => DaySelector::EitherDay {
            day_of_month: parse_cron_numeric_list(fields[2], "day_of_month")?,
            day_of_week: parse_cron_weekday_list(fields[4])?,
        },
    };
    Ok(CronSchedule {
        minute,
        hour,
        month,
        day,
    })
}

fn parse_cron_numeric_list(
    raw: &str,
    field: &str,
) -> Result<Vec<CronNumericTerm>, SchedulePatternTextError> {
    let mut terms = Vec::new();
    let mut single_values = Vec::new();
    for part in raw.split(',') {
        if part.is_empty() {
            return Err(SchedulePatternTextError::Invalid {
                reason: format!("empty term in cron {field} field"),
            });
        }
        if part == "*" {
            terms.push(CronNumericTerm::Every);
        } else if let Some(step_str) = part.strip_prefix("*/") {
            let step: u32 = step_str
                .parse()
                .map_err(|_| SchedulePatternTextError::Invalid {
                    reason: format!("invalid step {part:?} in cron {field} field"),
                })?;
            terms.push(CronNumericTerm::Step { step });
        } else if part.contains('-') || part.contains('/') {
            let (range_part, step) = match part.split_once('/') {
                Some((r, s)) => {
                    let parsed_step: u32 =
                        s.parse().map_err(|_| SchedulePatternTextError::Invalid {
                            reason: format!("invalid step {part:?} in cron {field} field"),
                        })?;
                    (r, parsed_step)
                }
                None => (part, 1),
            };
            let Some((start_s, end_s)) = range_part.split_once('-') else {
                return Err(SchedulePatternTextError::Invalid {
                    reason: format!("invalid range {part:?} in cron {field} field"),
                });
            };
            let start: i64 = start_s
                .parse()
                .map_err(|_| SchedulePatternTextError::Invalid {
                    reason: format!("invalid range start {part:?} in cron {field} field"),
                })?;
            let end: i64 = end_s
                .parse()
                .map_err(|_| SchedulePatternTextError::Invalid {
                    reason: format!("invalid range end {part:?} in cron {field} field"),
                })?;
            terms.push(CronNumericTerm::Range { start, end, step });
        } else {
            let val: i64 = part
                .parse()
                .map_err(|_| SchedulePatternTextError::Invalid {
                    reason: format!("invalid integer {part:?} in cron {field} field"),
                })?;
            single_values.push(val);
        }
    }
    if !single_values.is_empty() {
        terms.push(CronNumericTerm::Values {
            values: single_values,
        });
    }
    Ok(terms)
}

fn parse_cron_month_token(tok: &str) -> Result<Month, SchedulePatternTextError> {
    match tok.to_ascii_lowercase().as_str() {
        "1" | "jan" | "january" => Ok(Month::January),
        "2" | "feb" | "february" => Ok(Month::February),
        "3" | "mar" | "march" => Ok(Month::March),
        "4" | "apr" | "april" => Ok(Month::April),
        "5" | "may" => Ok(Month::May),
        "6" | "jun" | "june" => Ok(Month::June),
        "7" | "jul" | "july" => Ok(Month::July),
        "8" | "aug" | "august" => Ok(Month::August),
        "9" | "sep" | "september" => Ok(Month::September),
        "10" | "oct" | "october" => Ok(Month::October),
        "11" | "nov" | "november" => Ok(Month::November),
        "12" | "dec" | "december" => Ok(Month::December),
        _ => Err(SchedulePatternTextError::Invalid {
            reason: format!("invalid cron month token {tok:?}"),
        }),
    }
}

fn parse_cron_month_list(raw: &str) -> Result<Vec<CronEnumTerm<Month>>, SchedulePatternTextError> {
    let mut terms = Vec::new();
    let mut values = Vec::new();
    for part in raw.split(',') {
        if part.is_empty() {
            return Err(SchedulePatternTextError::Invalid {
                reason: "empty term in cron month field".to_owned(),
            });
        }
        if part == "*" {
            terms.push(CronEnumTerm::Every);
        } else if let Some(step_str) = part.strip_prefix("*/") {
            let step: u32 = step_str
                .parse()
                .map_err(|_| SchedulePatternTextError::Invalid {
                    reason: format!("invalid month step {part:?}"),
                })?;
            terms.push(CronEnumTerm::EnumStep { step });
        } else if part.contains('-') || part.contains('/') {
            let (range_part, step) = match part.split_once('/') {
                Some((r, s)) => (
                    r,
                    s.parse::<u32>()
                        .map_err(|_| SchedulePatternTextError::Invalid {
                            reason: format!("invalid month step {part:?}"),
                        })?,
                ),
                None => (part, 1),
            };
            let Some((start_s, end_s)) = range_part.split_once('-') else {
                return Err(SchedulePatternTextError::Invalid {
                    reason: format!("invalid month range {part:?}"),
                });
            };
            terms.push(CronEnumTerm::EnumRange {
                start: parse_cron_month_token(start_s)?,
                end: parse_cron_month_token(end_s)?,
                step,
            });
        } else {
            values.push(parse_cron_month_token(part)?);
        }
    }
    if !values.is_empty() {
        terms.push(CronEnumTerm::EnumValues { values });
    }
    Ok(terms)
}

/// The weekday range `start`-`end` with `step`, as its tokens name it.
///
/// `0-7` names the Sunday at both ends of a week: every day, or each
/// `step`-th day from Sunday on.
fn cron_weekday_range(
    (start_text, end_text): (&str, &str),
    step: u32,
) -> Result<CronEnumTerm<Weekday>, SchedulePatternTextError> {
    let start = parse_cron_weekday_token(start_text)?;
    let end = parse_cron_weekday_token(end_text)?;
    let whole_week = start == Weekday::Sunday && start_text != "7" && end_text == "7";
    Ok(match whole_week {
        true => CronEnumTerm::EnumStep { step },
        false => CronEnumTerm::EnumRange { start, end, step },
    })
}

fn parse_cron_weekday_token(tok: &str) -> Result<Weekday, SchedulePatternTextError> {
    // Classic crontab numbers: 0 or 7 = Sunday, 1 = Monday .. 6 = Saturday.
    match tok.to_ascii_lowercase().as_str() {
        "1" | "mon" | "monday" => Ok(Weekday::Monday),
        "2" | "tue" | "tuesday" => Ok(Weekday::Tuesday),
        "3" | "wed" | "wednesday" => Ok(Weekday::Wednesday),
        "4" | "thu" | "thursday" => Ok(Weekday::Thursday),
        "5" | "fri" | "friday" => Ok(Weekday::Friday),
        "6" | "sat" | "saturday" => Ok(Weekday::Saturday),
        "0" | "7" | "sun" | "sunday" => Ok(Weekday::Sunday),
        _ => Err(SchedulePatternTextError::Invalid {
            reason: format!("invalid cron weekday token {tok:?}"),
        }),
    }
}

fn parse_cron_weekday_list(
    raw: &str,
) -> Result<Vec<CronEnumTerm<Weekday>>, SchedulePatternTextError> {
    let mut terms = Vec::new();
    let mut values = Vec::new();
    for part in raw.split(',') {
        if part.is_empty() {
            return Err(SchedulePatternTextError::Invalid {
                reason: "empty term in cron day_of_week field".to_owned(),
            });
        }
        if part == "*" {
            terms.push(CronEnumTerm::Every);
        } else if let Some(step_str) = part.strip_prefix("*/") {
            let step: u32 = step_str
                .parse()
                .map_err(|_| SchedulePatternTextError::Invalid {
                    reason: format!("invalid weekday step {part:?}"),
                })?;
            terms.push(CronEnumTerm::EnumStep { step });
        } else if part.contains('-') || part.contains('/') {
            let (range_part, step) = match part.split_once('/') {
                Some((r, s)) => (
                    r,
                    s.parse::<u32>()
                        .map_err(|_| SchedulePatternTextError::Invalid {
                            reason: format!("invalid weekday step {part:?}"),
                        })?,
                ),
                None => (part, 1),
            };
            let Some((start_s, end_s)) = range_part.split_once('-') else {
                return Err(SchedulePatternTextError::Invalid {
                    reason: format!("invalid weekday range {part:?}"),
                });
            };
            terms.push(cron_weekday_range((start_s, end_s), step)?);
        } else {
            values.push(parse_cron_weekday_token(part)?);
        }
    }
    if !values.is_empty() {
        terms.push(CronEnumTerm::EnumValues { values });
    }
    Ok(terms)
}

/// One 400-year Gregorian cycle, as an exclusive day-offset bound. The calendar
/// repeats identically every 146097 days, so any satisfiable cron schedule
/// resolves within this many forward steps.
const MAX_CRON_SCAN_DAYS: i64 = 146097;

/// Forward-scan bounds for the calendar patterns. Each is far larger than the
/// worst case (a DST gap removes at most one candidate), so a satisfiable
/// pattern always resolves while a genuinely unsatisfiable one still terminates.
const HOURLY_SCAN_HOURS: i64 = 48;
const DAILY_SCAN_DAYS: i64 = 8;
const WEEKLY_SCAN_DAYS: i64 = 15;
const MONTHLY_SCAN_MONTHS: u32 = 24;

/// Calculate the next run time for a schedule pattern after a given reference time,
/// returning an error instead of panicking if `timezone` is unknown.
pub fn try_next_run_at(
    pattern: &SchedulePattern,
    after: DateTime<Utc>,
    timezone: &str,
) -> Result<Option<DateTime<Utc>>, InvalidTimezone> {
    let tz = parse_timezone(timezone)?;
    Ok(next_run_at_tz(pattern, after, tz))
}

fn next_run_at_tz(
    pattern: &SchedulePattern,
    after: DateTime<Utc>,
    tz: Tz,
) -> Option<DateTime<Utc>> {
    FireTimeRule::of(pattern).next_after(after, tz)
}

/// A pattern made ready for many reads of its next fire time: the terms of a
/// cron pattern are expanded once, not at each fire time of a walk.
enum FireTimeRule<'a> {
    Interval(&'a IntervalSchedule),
    Hourly(&'a HourlySchedule),
    Daily(&'a DailySchedule),
    Weekly(&'a WeeklySchedule),
    Monthly(&'a MonthlySchedule),
    Cron(CronFields),
}

impl<'a> FireTimeRule<'a> {
    fn of(pattern: &'a SchedulePattern) -> Self {
        match pattern {
            SchedulePattern::Interval(interval) => Self::Interval(interval),
            SchedulePattern::Hourly(hourly) => Self::Hourly(hourly),
            SchedulePattern::Daily(daily) => Self::Daily(daily),
            SchedulePattern::Weekly(weekly) => Self::Weekly(weekly),
            SchedulePattern::Monthly(monthly) => Self::Monthly(monthly),
            SchedulePattern::Cron(cron) => Self::Cron(CronFields::of(cron)),
        }
    }

    /// The first fire time strictly after `after`, or none when the pattern
    /// gives none. Pure.
    fn next_after(&self, after: DateTime<Utc>, tz: Tz) -> Option<DateTime<Utc>> {
        let local = after.with_timezone(&tz);
        match self {
            Self::Interval(interval) => next_interval(interval, after),
            Self::Hourly(hourly) => next_hourly(hourly, local, tz),
            Self::Daily(daily) => next_daily(daily, local, tz),
            Self::Weekly(weekly) => next_weekly(weekly, local, tz),
            Self::Monthly(monthly) => next_monthly(monthly, local, tz),
            Self::Cron(fields) => fields.next_after(local, tz),
        }
    }
}

/// Calculate the next run time for a schedule pattern after a given reference time.
///
/// Panics if `timezone` is not a valid IANA timezone name. Callers must
/// validate timezones upfront via `ScheduleConfig::validate()` or use
/// [`try_next_run_at`].
pub fn next_run_at(
    pattern: &SchedulePattern,
    after: DateTime<Utc>,
    timezone: &str,
) -> Option<DateTime<Utc>> {
    let tz: Tz = timezone.parse().expect("timezone validated at config time");
    next_run_at_tz(pattern, after, tz)
}

/// Truncate a UTC timestamp down to its whole-second floor (`subsec_nanos == 0`).
pub fn floor_to_whole_second(ts: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp(ts.timestamp(), 0).unwrap_or(ts)
}

/// Compute the initial `next_fire_at` strictly after `db_now` for a newly
/// registered or pattern-updated schedule.
///
/// For `Interval` patterns (`every >= 1s`), anchors at `floor_to_whole_second(db_now)`
/// so every interval slot falls on an exact whole second (zero sub-millisecond loss
/// in UUIDv7 fire IDs) while staying strictly greater than `db_now`.
pub fn initial_next_fire_at(
    pattern: &SchedulePattern,
    db_now: DateTime<Utc>,
    timezone: &str,
) -> Result<Option<DateTime<Utc>>, InvalidTimezone> {
    let tz = parse_timezone(timezone)?;
    match pattern {
        SchedulePattern::Interval(interval) => {
            let anchor = floor_to_whole_second(db_now);
            Ok(next_interval(interval, anchor))
        }
        SchedulePattern::Hourly(_)
        | SchedulePattern::Daily(_)
        | SchedulePattern::Weekly(_)
        | SchedulePattern::Monthly(_)
        | SchedulePattern::Cron(_) => Ok(next_run_at_tz(pattern, db_now, tz)),
    }
}

/// Compute up to `limit` (`1..=10,000`) fire times of `pattern` in `timezone`
/// falling within `[start, end)`, ordered ascending.
pub fn fire_times_between(
    pattern: &SchedulePattern,
    timezone: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    limit: usize,
) -> Result<Vec<DateTime<Utc>>, FireTimesError> {
    pattern
        .validate()
        .map_err(|reason| FireTimesError::InvalidPattern { reason })?;
    let tz = parse_timezone(timezone)?;
    if end < start {
        return Err(FireTimesError::EndBeforeStart { start, end });
    }
    if limit == 0 || limit > FIRE_TIMES_READ_MAXIMUM {
        return Err(FireTimesError::LimitOutOfRange { limit });
    }
    if start == end {
        return Ok(Vec::new());
    }

    let mut out = Vec::with_capacity(limit.min(64));
    match pattern {
        SchedulePattern::Interval(interval) => {
            let Ok(step) = chrono::Duration::from_std(interval.every) else {
                return Ok(out);
            };
            if step.is_zero() {
                return Ok(out);
            }
            let mut cur = start;
            while cur < end && out.len() < limit {
                out.push(cur);
                let Some(next) = cur.checked_add_signed(step) else {
                    break;
                };
                cur = next;
            }
        }
        SchedulePattern::Hourly(_)
        | SchedulePattern::Daily(_)
        | SchedulePattern::Weekly(_)
        | SchedulePattern::Monthly(_)
        | SchedulePattern::Cron(_) => {
            let rule = FireTimeRule::of(pattern);
            let mut cursor = start - chrono::Duration::nanoseconds(1);
            while out.len() < limit {
                let Some(next) = rule.next_after(cursor, tz) else {
                    break;
                };
                if next >= end {
                    break;
                }
                out.push(next);
                cursor = next;
            }
        }
    }
    Ok(out)
}

/// Like [`fire_times_between`], for a stored schedule: the fire times of an
/// `Interval` pattern are `anchor + k × every` for `k >= 0`, where `anchor` is
/// the first fire time of the schedule (the first registration, or the last
/// change of its pattern or time zone), so they do not move with `start`.
/// The fire times of every other pattern do not depend on the anchor. Pure.
///
/// Errors: [`FireTimesError`], as [`fire_times_between`];
/// [`FireTimesError::AnchorOutOfRange`] when `start` is so far after
/// `anchor` that the first fire time at or after `start` does not fit a time.
pub fn fire_times_after_anchor(
    pattern: &SchedulePattern,
    timezone: &str,
    anchor: DateTime<Utc>,
    window: (DateTime<Utc>, DateTime<Utc>),
    limit: usize,
) -> Result<Vec<DateTime<Utc>>, FireTimesError> {
    let (start, end) = window;
    let SchedulePattern::Interval(interval) = pattern else {
        return fire_times_between(pattern, timezone, start, end, limit);
    };
    // The checks of `fire_times_between`, on the window that this call keeps.
    let checked = fire_times_between(pattern, timezone, start, start, limit)?;
    drop(checked);
    if end < start {
        return Err(FireTimesError::EndBeforeStart { start, end });
    }
    let Ok(step) = chrono::Duration::from_std(interval.every) else {
        return Ok(Vec::new());
    };
    let step_micros = match step.num_microseconds() {
        Some(micros) if micros > 0 => micros,
        Some(_) | None => return Ok(Vec::new()),
    };
    let out_of_range = || FireTimesError::AnchorOutOfRange { anchor, start };
    let first = match start <= anchor {
        true => anchor,
        false => {
            let behind = (start - anchor)
                .num_microseconds()
                .ok_or_else(out_of_range)?;
            let steps = behind.div_euclid(step_micros) + i64::from(behind % step_micros != 0);
            let skipped = step.checked_mul(i32::try_from(steps).map_err(|_| out_of_range())?);
            anchor
                .checked_add_signed(skipped.ok_or_else(out_of_range)?)
                .ok_or_else(out_of_range)?
        }
    };
    let mut times = Vec::with_capacity(limit.min(64));
    let mut current = first;
    while current < end && times.len() < limit {
        times.push(current);
        match current.checked_add_signed(step) {
            Some(next) => current = next,
            None => break,
        }
    }
    Ok(times)
}

/// Check whether `fire_time` is an exact fire time of `pattern` in `timezone`.
///
/// Schedules fire on whole seconds only. For `Interval` patterns, when
/// `interval_anchor` (typically `perennial_schedule_state.next_fire_at`) is
/// supplied, verifies that `fire_time` aligns to an exact integer multiple of
/// `interval.every` from that anchor.
pub fn is_fire_time_of_pattern(
    pattern: &SchedulePattern,
    timezone: &str,
    fire_time: DateTime<Utc>,
    interval_anchor: Option<DateTime<Utc>>,
) -> Result<bool, InvalidTimezone> {
    let tz = parse_timezone(timezone)?;
    if fire_time.timestamp_subsec_nanos() != 0 {
        return Ok(false);
    }
    match pattern {
        SchedulePattern::Interval(interval) => {
            if interval.validate().is_err() {
                return Ok(false);
            }
            let Some(anchor) = interval_anchor else {
                return Ok(true);
            };
            let every_us = i128::from(interval.every.as_secs()) * 1_000_000;
            if every_us <= 0 {
                return Ok(false);
            }
            let diff_us = diff_micros_i128(fire_time, anchor);
            Ok(diff_us.rem_euclid(every_us) == 0)
        }
        SchedulePattern::Hourly(_)
        | SchedulePattern::Daily(_)
        | SchedulePattern::Weekly(_)
        | SchedulePattern::Monthly(_)
        | SchedulePattern::Cron(_) => {
            let probe = fire_time - chrono::Duration::seconds(1);
            Ok(next_run_at_tz(pattern, probe, tz) == Some(fire_time))
        }
    }
}

fn diff_micros_i128(later: DateTime<Utc>, earlier: DateTime<Utc>) -> i128 {
    let secs = i128::from(later.timestamp()) - i128::from(earlier.timestamp());
    let sub_us =
        i128::from(later.timestamp_subsec_micros()) - i128::from(earlier.timestamp_subsec_micros());
    secs * 1_000_000 + sub_us
}

fn saturating_i128_to_i32(v: i128) -> i32 {
    if v <= 0 {
        0
    } else if v >= i128::from(i32::MAX) {
        i32::MAX
    } else {
        v as i32
    }
}

/// Plan the due slots to fire and the skipped count for an active schedule
/// (`firing_state = 1`) whose locked `current_next_fire_at <= db_now`.
///
/// - A fire time that passed while the schedule was paused is a due fire time
///   like any other: it waits for the resume, and `catch_up` decides which of
///   the missed times fire.
/// - Among remaining due fire times (`<= db_now`), only the newest `catch_up`
///   (`>= 1`, unbounded upper cap) are eligible to fire; older ones are counted
///   in `skipped`.
/// - Emits at most `max_batch` (`>= 1`) slots oldest-first and sets `next_fire_at`
///   to the slot immediately following the emitted batch so large catch-up
///   windows drain cleanly across bounded transactions without re-skipping.
pub fn compute_due_slots(
    pattern: &SchedulePattern,
    timezone: &str,
    current_next_fire_at: DateTime<Utc>,
    catch_up: i32,
    db_now: DateTime<Utc>,
    max_batch: usize,
) -> Result<Option<DueSlotsPlan>, InvalidTimezone> {
    let tz = parse_timezone(timezone)?;
    if current_next_fire_at > db_now {
        return Ok(None);
    }
    let catch_up_i128 = i128::from(catch_up.max(1));
    let batch_cap = max_batch.max(1);

    if let SchedulePattern::Interval(interval) = pattern {
        let every_secs = interval.every.as_secs();
        let every_us = i128::from(every_secs) * 1_000_000;
        let Ok(step) = chrono::Duration::from_std(interval.every) else {
            return Ok(None);
        };
        if every_us <= 0 || step.is_zero() {
            return Ok(None);
        }

        let elapsed_us = diff_micros_i128(db_now, current_next_fire_at);
        let total_due: i128 = (elapsed_us / every_us) + 1;

        let eligible = total_due;
        let beyond_catch_up = (eligible - catch_up_i128).max(0);
        let total_skipped = beyond_catch_up;
        let remaining_to_fire = eligible - beyond_catch_up;
        let emit_count = remaining_to_fire.min(batch_cap as i128) as usize;

        let mut slots_to_fire = Vec::with_capacity(emit_count);
        for offset in 0..emit_count {
            let idx = total_skipped + (offset as i128);
            let delta_secs = idx.saturating_mul(i128::from(every_secs));
            let Some(delta_i64) = i64::try_from(delta_secs).ok() else {
                break;
            };
            let Some(slot) =
                current_next_fire_at.checked_add_signed(chrono::Duration::seconds(delta_i64))
            else {
                break;
            };
            slots_to_fire.push(slot);
        }
        let next_idx = total_skipped + (slots_to_fire.len() as i128);
        let next_delta_secs = next_idx.saturating_mul(i128::from(every_secs));
        let next_fire_at = i64::try_from(next_delta_secs)
            .ok()
            .and_then(|s| current_next_fire_at.checked_add_signed(chrono::Duration::seconds(s)))
            .unwrap_or(db_now + step);

        return Ok(Some(DueSlotsPlan {
            skipped: saturating_i128_to_i32(total_skipped),
            slots_to_fire,
            next_fire_at,
        }));
    }

    // Calendar patterns (Hourly, Daily, Weekly, Monthly, Cron): O(1) extra memory
    // two-pointer walk across arbitrary catch_up bounds.
    let mut cursor = current_next_fire_at;

    if cursor > db_now {
        return Ok(Some(DueSlotsPlan {
            skipped: 0,
            slots_to_fire: Vec::new(),
            next_fire_at: cursor,
        }));
    }

    let rule = FireTimeRule::of(pattern);
    let mut tail = cursor;
    let mut eligible_count: i128 = 0;
    let mut skipped_catch_up: i128 = 0;
    let mut after_all_due = cursor;

    while cursor <= db_now {
        eligible_count += 1;
        if eligible_count > catch_up_i128 {
            skipped_catch_up += 1;
            let Some(next_tail) = rule.next_after(tail, tz) else {
                return Ok(None);
            };
            tail = next_tail;
        }
        let Some(next) = rule.next_after(cursor, tz) else {
            return Ok(None);
        };
        cursor = next;
        after_all_due = next;
    }

    let remaining_to_fire = eligible_count - skipped_catch_up;
    let emit_count = remaining_to_fire.min(batch_cap as i128) as usize;
    let mut slots_to_fire = Vec::with_capacity(emit_count);
    let mut emit_cursor = tail;
    for _ in 0..emit_count {
        slots_to_fire.push(emit_cursor);
        let Some(next) = rule.next_after(emit_cursor, tz) else {
            return Ok(None);
        };
        emit_cursor = next;
    }
    let next_fire_at = if emit_count == 0 {
        after_all_due
    } else {
        emit_cursor
    };

    Ok(Some(DueSlotsPlan {
        skipped: saturating_i128_to_i32(skipped_catch_up),
        slots_to_fire,
        next_fire_at,
    }))
}

/// The instant `interval.every` after `after`; none for a length of zero,
/// which the config refuses, or a length that `chrono` cannot hold.
fn next_interval(interval: &IntervalSchedule, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
    match chrono::Duration::from_std(interval.every) {
        Ok(length) if !length.is_zero() => after.checked_add_signed(length),
        Ok(_zero) => None,
        Err(_out_of_range) => None,
    }
}

/// The next fire time of `pattern` in `timezone` strictly after `at`, or none
/// when the pattern gives none (an invalid interval length or a calendar time
/// that cannot be represented).
///
/// Errors: [`InvalidTimezone`] for a time zone that is not a known IANA name.
pub fn next_fire_time_after(
    pattern: &SchedulePattern,
    timezone: &str,
    at: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, InvalidTimezone> {
    let tz = parse_timezone(timezone)?;
    match pattern {
        SchedulePattern::Interval(interval) => Ok(next_interval(interval, at)),
        SchedulePattern::Hourly(_)
        | SchedulePattern::Daily(_)
        | SchedulePattern::Weekly(_)
        | SchedulePattern::Monthly(_)
        | SchedulePattern::Cron(_) => Ok(next_run_at_tz(pattern, at, tz)),
    }
}

fn next_hourly(hourly: &HourlySchedule, local: DateTime<Tz>, tz: Tz) -> Option<DateTime<Utc>> {
    let target_minute = hourly.minute;
    let target_second = hourly.second;

    // Scan forward hour by hour in WALL-CLOCK terms (HH:mm:ss -> next HH:mm:ss),
    // skipping any candidate that lands in a DST gap (`earliest()` is `None`).
    // Incrementing the naive wall-clock time keeps the target minute aligned,
    // unlike advancing the instant, which would distort it across a transition.
    let mut naive = local
        .date_naive()
        .and_hms_opt(local.hour(), target_minute, target_second)?;
    for _ in 0..HOURLY_SCAN_HOURS {
        if let Some(candidate) = tz.from_local_datetime(&naive).earliest() {
            if candidate > local {
                return Some(candidate.with_timezone(&Utc));
            }
        }
        naive += chrono::Duration::hours(1);
    }
    None
}

fn next_daily(daily: &DailySchedule, local: DateTime<Tz>, tz: Tz) -> Option<DateTime<Utc>> {
    let target = daily.time;

    // Scan forward day by day, skipping days whose target wall-clock time falls
    // in a DST gap (`earliest()` is `None`), until a candidate strictly after
    // `local` resolves. A satisfiable daily pattern resolves within a day or two.
    for day_offset in 0..DAILY_SCAN_DAYS {
        let day = local.date_naive() + chrono::Duration::days(day_offset);
        let naive = day.and_time(target);
        let Some(candidate) = tz.from_local_datetime(&naive).earliest() else {
            continue;
        };
        if candidate > local {
            return Some(candidate.with_timezone(&Utc));
        }
    }
    None
}

fn next_weekly(weekly: &WeeklySchedule, local: DateTime<Tz>, tz: Tz) -> Option<DateTime<Utc>> {
    if weekly.weekdays.is_empty() {
        return None;
    }

    let target_time = weekly.time;

    // Scan forward day by day, skipping any target that falls in a DST gap
    // (`earliest()` is `None`). The window spans more than two weeks so a
    // spring-forward Sunday still resolves to the following week's occurrence
    // (parity with the widened hourly/daily/monthly scans; C1).
    for offset in 0..WEEKLY_SCAN_DAYS {
        let day = local.date_naive() + chrono::Duration::days(offset);
        let weekday = day.weekday();

        if !weekly
            .weekdays
            .iter()
            .any(|d| to_chrono_weekday(d) == weekday)
        {
            continue;
        }

        let candidate = day.and_time(target_time);
        let Some(candidate) = tz.from_local_datetime(&candidate).earliest() else {
            continue;
        };

        if candidate > local {
            return Some(candidate.with_timezone(&Utc));
        }
    }

    None
}

fn next_monthly(monthly: &MonthlySchedule, local: DateTime<Tz>, tz: Tz) -> Option<DateTime<Utc>> {
    let target_day = monthly.day_of_month;
    let target_time = monthly.time;

    // Scan forward month by month, skipping a month that has no such day (day 31
    // in a 30-day month, days 29-31 in February) or whose target wall-clock time
    // falls in a DST gap (`try_monthly_candidate` is `None`), until a candidate
    // strictly after `local` resolves. Python `_calculate_monthly` skips the
    // same months. A satisfiable monthly pattern resolves within a few months.
    let mut year = local.year();
    let mut month = local.month();
    for _ in 0..MONTHLY_SCAN_MONTHS {
        if let Some(candidate) = try_monthly_candidate(year, month, target_day, target_time, tz) {
            if candidate > local {
                return Some(candidate.with_timezone(&Utc));
            }
        }
        (year, month) = if month == 12 {
            (year + 1, 1)
        } else {
            (year, month + 1)
        };
    }
    None
}

/// The run of `day` at `time` in the given month, or `None` when the month
/// has no such day or the wall-clock time falls in a DST gap.
fn try_monthly_candidate(
    year: i32,
    month: u32,
    day: u32,
    time: NaiveTime,
    tz: Tz,
) -> Option<DateTime<Tz>> {
    let date = chrono::NaiveDate::from_ymd_opt(year, month, day)?;
    let datetime = date.and_time(time);
    tz.from_local_datetime(&datetime).earliest()
}

/// Expand numeric cron terms over `field`'s domain directly into a 64-bit
/// bitmask (bits `0..=63`, zero heap allocations). Pure.
fn expand_cron_numeric_mask(terms: &[CronNumericTerm], field: IntBound) -> u64 {
    let (lo, hi) = signed_domain(field);
    let mut mask = 0_u64;
    for term in terms {
        match term {
            CronNumericTerm::Every => {
                for value in lo..=hi {
                    mask |= 1_u64 << (value as u32);
                }
            }
            CronNumericTerm::Step { step } => {
                let step = (*step as i64).max(1);
                let mut value = lo;
                while value <= hi {
                    mask |= 1_u64 << (value as u32);
                    value += step;
                }
            }
            CronNumericTerm::Values { values } => {
                for &value in values {
                    if value >= lo && value <= hi {
                        mask |= 1_u64 << (value as u32);
                    }
                }
            }
            CronNumericTerm::Range { start, end, step } => {
                let step = (*step as i64).max(1);
                let mut value = *start;
                while value <= *end {
                    if value >= lo && value <= hi {
                        mask |= 1_u64 << (value as u32);
                    }
                    value += step;
                }
            }
        }
    }
    mask
}

/// Expand enum cron terms over `[lo, hi]` directly into a 64-bit bitmask
/// (zero heap allocations). Pure.
fn expand_cron_enum_mask<T: CronOrdinal>(terms: &[CronEnumTerm<T>], lo: i64, hi: i64) -> u64 {
    let mut mask = 0_u64;
    for term in terms {
        match term {
            CronEnumTerm::Every => {
                for value in lo..=hi {
                    mask |= 1_u64 << (value as u32);
                }
            }
            CronEnumTerm::EnumStep { step } => {
                let step = (*step as i64).max(1);
                let mut value = lo;
                while value <= hi {
                    mask |= 1_u64 << (value as u32);
                    value += step;
                }
            }
            CronEnumTerm::EnumValues { values } => {
                for value in values {
                    mask |= 1_u64 << (value.cron_ordinal() as u32);
                }
            }
            CronEnumTerm::EnumRange { start, end, step } => {
                let step = (*step as i64).max(1);
                let mut value = start.cron_ordinal();
                let end = end.ordinal_as_range_end(*start);
                while value <= end {
                    mask |= 1_u64 << (T::domain_ordinal(value) as u32);
                    value += step;
                }
            }
        }
    }
    mask
}

/// Stack-backed per-date predicate built from a [`DaySelector`] with zero heap
/// allocations. Weekday ordinals use Sunday=0..Saturday=6 (`num_days_from_sunday`);
/// day-of-month uses calendar day `1..=31`.
#[derive(Clone, Copy)]
enum CronDayMatcher {
    EveryDay,
    ByMonthDay(u32),
    ByWeekday(u8),
    EitherDay { dom: u32, dow: u8 },
    BothDays { dom: u32, dow: u8 },
}

impl CronDayMatcher {
    fn of(day: &DaySelector) -> Self {
        match day {
            DaySelector::EveryDay => Self::EveryDay,
            DaySelector::ByMonthDay { day_of_month } => {
                Self::ByMonthDay(expand_cron_numeric_mask(day_of_month, CRON_DAY_OF_MONTH) as u32)
            }
            DaySelector::ByWeekday { day_of_week } => Self::ByWeekday(expand_cron_enum_mask(
                day_of_week,
                CRON_WEEKDAY_FIRST,
                CRON_WEEKDAY_LAST,
            ) as u8),
            DaySelector::EitherDay {
                day_of_month,
                day_of_week,
            } => Self::EitherDay {
                dom: expand_cron_numeric_mask(day_of_month, CRON_DAY_OF_MONTH) as u32,
                dow: expand_cron_enum_mask(day_of_week, CRON_WEEKDAY_FIRST, CRON_WEEKDAY_LAST)
                    as u8,
            },
            DaySelector::BothDays {
                day_of_month,
                day_of_week,
            } => Self::BothDays {
                dom: expand_cron_numeric_mask(day_of_month, CRON_DAY_OF_MONTH) as u32,
                dow: expand_cron_enum_mask(day_of_week, CRON_WEEKDAY_FIRST, CRON_WEEKDAY_LAST)
                    as u8,
            },
        }
    }

    fn matches(self, date: NaiveDate) -> bool {
        let dom_bit = 1_u32 << date.day();
        let dow_bit = 1_u8 << date.weekday().num_days_from_sunday();
        match self {
            Self::EveryDay => true,
            Self::ByMonthDay(dom) => (dom & dom_bit) != 0,
            Self::ByWeekday(dow) => (dow & dow_bit) != 0,
            Self::EitherDay { dom, dow } => (dom & dom_bit) != 0 || (dow & dow_bit) != 0,
            Self::BothDays { dom, dow } => (dom & dom_bit) != 0 && (dow & dow_bit) != 0,
        }
    }
}

/// The fields of a cron pattern, expanded over their domains as compact
/// bitmasks (24 bytes, `Copy`, zero heap allocations).
#[derive(Clone, Copy)]
struct CronFields {
    /// Bit `m` (`0..=59`) is set when minute `m` matches.
    minutes: u64,
    /// Bit `h` (`0..=23`) is set when hour `h` matches.
    hours: u32,
    /// Bit `mo` (`1..=12`) is set when month `mo` matches.
    months: u16,
    day: CronDayMatcher,
}

impl CronFields {
    fn of(cron: &CronSchedule) -> Self {
        Self {
            minutes: expand_cron_numeric_mask(&cron.minute, CRON_MINUTE),
            hours: expand_cron_numeric_mask(&cron.hour, CRON_HOUR) as u32,
            months: expand_cron_enum_mask(&cron.month, CRON_MONTH_FIRST, CRON_MONTH_LAST) as u16,
            day: CronDayMatcher::of(&cron.day),
        }
    }

    /// The first fire time after `local`, or none in a whole Gregorian cycle.
    ///
    /// Scans forward day by day, resolving each candidate wall-clock time via
    /// `from_local_datetime(..).earliest()` so DST gaps (nonexistent local
    /// times) are skipped. Fires at second :00.
    fn next_after(&self, local: DateTime<Tz>, tz: Tz) -> Option<DateTime<Utc>> {
        let first_date = local.date_naive();
        for day_offset in 0..MAX_CRON_SCAN_DAYS {
            let date = first_date + chrono::Duration::days(day_offset);
            if (self.months & (1_u16 << date.month())) == 0 || !self.day.matches(date) {
                continue;
            }
            // On the day of `local`, a wall-clock time before that of `local`
            // is no later instant: a repeated time counts by its first pass.
            let from = match day_offset {
                0 => (local.hour(), local.minute()),
                _ => (0, 0),
            };
            if let Some(found) = self.first_on(date, from, local, tz) {
                return Some(found.with_timezone(&Utc));
            }
        }
        None
    }

    /// The first fire time on `date` at or after the hour and minute `from`
    /// that is after `local`.
    fn first_on(
        &self,
        date: NaiveDate,
        from: (u32, u32),
        local: DateTime<Tz>,
        tz: Tz,
    ) -> Option<DateTime<Tz>> {
        let (from_hour, from_minute) = from;
        let mut remaining_hours = self.hours & (!0_u32 << from_hour);
        while remaining_hours != 0 {
            let hour = remaining_hours.trailing_zeros();
            remaining_hours &= remaining_hours - 1;
            let min_start = if hour > from_hour { 0 } else { from_minute };
            let mut remaining_minutes = self.minutes & (!0_u64 << min_start);
            while remaining_minutes != 0 {
                let minute = remaining_minutes.trailing_zeros();
                remaining_minutes &= remaining_minutes - 1;
                let candidate = date
                    .and_hms_opt(hour, minute, 0)
                    .and_then(|naive| tz.from_local_datetime(&naive).earliest())
                    .filter(|candidate| *candidate > local);
                if candidate.is_some() {
                    return candidate;
                }
            }
        }
        None
    }
}

/// Determine whether a schedule should fire at the given check time.
///
/// This mirrors Python's `should_run_now(next_run_at, check_time)`:
/// - Returns `true` if `next_run_at` is `None` (first run — should execute).
/// - Returns `true` if `next_run_at <= check_time` (schedule is due).
/// - Returns `false` otherwise (schedule is in the future).
#[cfg(any(test, feature = "test-support"))]
pub fn should_run_now(next_run_at: Option<DateTime<Utc>>, check_time: DateTime<Utc>) -> bool {
    match next_run_at {
        None => true,
        Some(next) => next <= check_time,
    }
}

fn to_chrono_weekday(day: &crate::core::config::Weekday) -> chrono::Weekday {
    match day {
        crate::core::config::Weekday::Monday => chrono::Weekday::Mon,
        crate::core::config::Weekday::Tuesday => chrono::Weekday::Tue,
        crate::core::config::Weekday::Wednesday => chrono::Weekday::Wed,
        crate::core::config::Weekday::Thursday => chrono::Weekday::Thu,
        crate::core::config::Weekday::Friday => chrono::Weekday::Fri,
        crate::core::config::Weekday::Saturday => chrono::Weekday::Sat,
        crate::core::config::Weekday::Sunday => chrono::Weekday::Sun,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn utc(year: i32, month: u32, day: u32, hour: u32, min: u32, sec: u32) -> DateTime<Utc> {
        chrono::NaiveDate::from_ymd_opt(year, month, day)
            .unwrap()
            .and_hms_opt(hour, min, sec)
            .unwrap()
            .and_utc()
    }

    #[test]
    fn interval_30s() {
        let pattern = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(30),
        });
        let after = utc(2025, 1, 1, 12, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 1, 1, 12, 0, 30));
    }

    #[test]
    fn interval_zero_returns_none() {
        let pattern = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::ZERO,
        });
        let after = utc(2025, 1, 1, 12, 0, 0);
        assert!(next_run_at(&pattern, after, "UTC").is_none());
    }

    #[test]
    fn hourly_future_minute_same_hour() {
        let pattern = SchedulePattern::Hourly(HourlySchedule {
            minute: 30,
            second: 0,
        });
        let after = utc(2025, 1, 1, 12, 15, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 1, 1, 12, 30, 0));
    }

    #[test]
    fn hourly_past_minute_goes_to_next_hour() {
        let pattern = SchedulePattern::Hourly(HourlySchedule {
            minute: 10,
            second: 0,
        });
        let after = utc(2025, 1, 1, 12, 30, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 1, 1, 13, 10, 0));
    }

    #[test]
    fn daily_future_time_same_day() {
        let pattern = SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(18, 0, 0).unwrap(),
        });
        let after = utc(2025, 1, 1, 12, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 1, 1, 18, 0, 0));
    }

    #[test]
    fn daily_past_time_goes_to_tomorrow() {
        let pattern = SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(8, 0, 0).unwrap(),
        });
        let after = utc(2025, 1, 1, 12, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 1, 2, 8, 0, 0));
    }

    #[test]
    fn weekly_correct_day() {
        let pattern = SchedulePattern::Weekly(WeeklySchedule {
            weekdays: vec![crate::core::config::Weekday::Wednesday],
            time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
        });
        // 2025-01-06 is Monday
        let after = utc(2025, 1, 6, 12, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        // Next Wednesday is Jan 8
        assert_eq!(next, utc(2025, 1, 8, 9, 0, 0));
    }

    #[test]
    fn monthly_future_day() {
        let pattern = SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 15,
            time: NaiveTime::from_hms_opt(10, 0, 0).unwrap(),
        });
        let after = utc(2025, 1, 10, 12, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 1, 15, 10, 0, 0));
    }

    #[test]
    fn monthly_past_day_goes_to_next_month() {
        let pattern = SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 5,
            time: NaiveTime::from_hms_opt(10, 0, 0).unwrap(),
        });
        let after = utc(2025, 1, 10, 12, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 2, 5, 10, 0, 0));
    }

    /// Day=31 in February skips to March 31.
    #[test]
    fn monthly_day_doesnt_exist_skips_to_next_valid_month() {
        let pattern = SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 31,
            time: NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        });
        let after = utc(2025, 2, 1, 0, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 3, 31, 0, 0, 0));
    }

    #[test]
    fn monthly_day_30_skips_february_lands_on_march() {
        let pattern = SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 30,
            time: NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
        });
        let after = utc(2025, 1, 31, 0, 0, 0);
        let next = next_run_at(&pattern, after, "UTC").unwrap();
        assert_eq!(next, utc(2025, 3, 30, 12, 0, 0));
    }

    /// Day 29 fires on 29 February in a leap year and skips February otherwise.
    #[test]
    fn monthly_day_29_fires_in_february_of_a_leap_year_only() {
        let pattern = SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 29,
            time: NaiveTime::from_hms_opt(8, 0, 0).unwrap(),
        });
        let leap = next_run_at(&pattern, utc(2024, 2, 1, 0, 0, 0), "UTC").unwrap();
        assert_eq!(leap, utc(2024, 2, 29, 8, 0, 0));
        let common = next_run_at(&pattern, utc(2025, 2, 1, 0, 0, 0), "UTC").unwrap();
        assert_eq!(common, utc(2025, 3, 29, 8, 0, 0));
    }

    // --- should_run_now tests ---

    #[test]
    fn should_run_now_none_returns_true() {
        // First run (next_run_at is None) should always fire.
        let check_time = utc(2025, 6, 15, 12, 0, 0);
        assert!(should_run_now(None, check_time));
    }

    #[test]
    fn should_run_now_past_returns_true() {
        // next_run_at is in the past relative to check_time.
        let next = utc(2025, 6, 15, 11, 0, 0);
        let check = utc(2025, 6, 15, 12, 0, 0);
        assert!(should_run_now(Some(next), check));
    }

    #[test]
    fn should_run_now_equal_returns_true() {
        // next_run_at is exactly check_time — should fire.
        let t = utc(2025, 6, 15, 12, 0, 0);
        assert!(should_run_now(Some(t), t));
    }

    #[test]
    fn should_run_now_future_returns_false() {
        // next_run_at is in the future — should NOT fire.
        let next = utc(2025, 6, 15, 13, 0, 0);
        let check = utc(2025, 6, 15, 12, 0, 0);
        assert!(!should_run_now(Some(next), check));
    }

    // --- cron matcher tests (ported from Python TestCalculateNextRunCron) ---

    use crate::core::config::{
        CronEnumTerm, CronNumericTerm, CronSchedule, DaySelector, Month, Weekday,
    };

    fn num_values(values: Vec<i64>) -> CronNumericTerm {
        CronNumericTerm::Values { values }
    }

    /// A cron schedule with every-minute/every-hour/every-month and the given
    /// day selector (mirrors Python's `_every_minute_hour`).
    fn every_minute_hour(day: DaySelector) -> CronSchedule {
        CronSchedule {
            minute: vec![CronNumericTerm::Every],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day,
        }
    }

    #[test]
    fn cron_wall_clock_alignment_every_four_hours() {
        let pattern = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![CronNumericTerm::Step { step: 4 }],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        });
        let next = next_run_at(&pattern, utc(2026, 5, 31, 9, 13, 0), "UTC").unwrap();
        assert_eq!(next, utc(2026, 5, 31, 12, 0, 0));
    }

    #[test]
    fn cron_minute_step_within_hour() {
        let pattern = SchedulePattern::Cron(CronSchedule {
            minute: vec![CronNumericTerm::Step { step: 15 }],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        });
        let next = next_run_at(&pattern, utc(2026, 5, 31, 9, 7, 0), "UTC").unwrap();
        assert_eq!(next, utc(2026, 5, 31, 9, 15, 0));
    }

    #[test]
    fn cron_month_restriction_skips_to_next_year() {
        let pattern = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: vec![CronEnumTerm::EnumValues {
                values: vec![Month::February],
            }],
            day: DaySelector::EveryDay,
        });
        let next = next_run_at(&pattern, utc(2026, 5, 31, 9, 0, 0), "UTC").unwrap();
        assert_eq!(next, utc(2027, 2, 1, 0, 0, 0));
    }

    #[test]
    fn cron_either_day_takes_earliest() {
        let pattern = SchedulePattern::Cron(every_minute_hour(DaySelector::EitherDay {
            day_of_month: vec![num_values(vec![13])],
            day_of_week: vec![CronEnumTerm::EnumValues {
                values: vec![Weekday::Friday],
            }],
        }));
        // base is Sunday 2026-05-31; next Friday is 2026-06-05 (before the 13th).
        let next = next_run_at(&pattern, utc(2026, 5, 31, 12, 0, 0), "UTC").unwrap();
        assert_eq!(
            next.date_naive(),
            NaiveDate::from_ymd_opt(2026, 6, 5).unwrap()
        );
    }

    #[test]
    fn cron_both_days_requires_friday_the_thirteenth() {
        let pattern = SchedulePattern::Cron(every_minute_hour(DaySelector::BothDays {
            day_of_month: vec![num_values(vec![13])],
            day_of_week: vec![CronEnumTerm::EnumValues {
                values: vec![Weekday::Friday],
            }],
        }));
        let next = next_run_at(&pattern, utc(2026, 5, 31, 12, 0, 0), "UTC").unwrap();
        assert_eq!(
            next.date_naive(),
            NaiveDate::from_ymd_opt(2026, 11, 13).unwrap()
        );
    }

    #[test]
    fn cron_leap_day_resolves_to_next_leap_year() {
        let pattern = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: vec![CronEnumTerm::EnumValues {
                values: vec![Month::February],
            }],
            day: DaySelector::ByMonthDay {
                day_of_month: vec![num_values(vec![29])],
            },
        });
        let next = next_run_at(&pattern, utc(2026, 5, 31, 9, 0, 0), "UTC").unwrap();
        assert_eq!(next, utc(2028, 2, 29, 0, 0, 0));
    }

    #[test]
    fn cron_result_is_utc_aware_for_non_utc_tz() {
        let pattern = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![12])],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        });
        // 12:00 America/New_York on 2026-05-31 (EDT, UTC-4) == 16:00 UTC.
        let next = next_run_at(&pattern, utc(2026, 5, 31, 9, 0, 0), "America/New_York").unwrap();
        assert_eq!(next, utc(2026, 5, 31, 16, 0, 0));
    }

    #[test]
    fn cron_dst_spring_forward_gap_skipped() {
        // A 02:30 cron in America/New_York: 2026-03-08 02:30 is the nonexistent
        // spring-forward instant, so the matcher skips it and fires on 03-09 at
        // 02:30 EDT (== 06:30 UTC). `next_daily` now scans forward and skips the
        // gap identically (C5), so the Python equivalence cron_run == daily_run
        // holds in this port too.
        let cron = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![30])],
            hour: vec![num_values(vec![2])],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        });
        let daily = SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(2, 30, 0).unwrap(),
        });
        let base = utc(2026, 3, 7, 12, 0, 0);
        let cron_run = next_run_at(&cron, base, "America/New_York").unwrap();
        let daily_run = next_run_at(&daily, base, "America/New_York").unwrap();
        assert_eq!(cron_run, utc(2026, 3, 9, 6, 30, 0));
        assert_eq!(daily_run, cron_run);
    }

    #[test]
    fn daily_dst_spring_forward_gap_not_disabled() {
        // C5: a daily 02:30 schedule in America/New_York whose target lands in
        // the 2026-03-08 spring-forward gap must not return `None`; it fires the
        // next day at 02:30 EDT (== 06:30 UTC) instead of permanently stopping.
        let pattern = SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(2, 30, 0).unwrap(),
        });
        // Reference just before the gap day's target time.
        let after = utc(2026, 3, 8, 6, 0, 0); // 01:00 EST
        let next = next_run_at(&pattern, after, "America/New_York").unwrap();
        assert_eq!(next, utc(2026, 3, 9, 6, 30, 0));
    }

    #[test]
    fn monthly_dst_spring_forward_gap_not_disabled() {
        // C6: a monthly schedule whose target day/time lands in a DST gap must
        // not return `None`. day=8 02:30 America/New_York: 2026-03-08 02:30 is
        // the gap, so it skips March and fires 2026-04-08 02:30 EDT (06:30 UTC).
        let pattern = SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 8,
            time: NaiveTime::from_hms_opt(2, 30, 0).unwrap(),
        });
        // Reference after Feb 8 so "this month" (Feb) is past.
        let after = utc(2026, 2, 9, 0, 0, 0);
        let next = next_run_at(&pattern, after, "America/New_York").unwrap();
        assert_eq!(next, utc(2026, 4, 8, 6, 30, 0));
    }

    #[test]
    fn weekly_dst_spring_forward_gap_not_disabled() {
        // C1: a weekly Sunday 02:30 schedule in America/New_York whose next
        // occurrence lands in the 2026-03-08 spring-forward gap must not return
        // `None`. From the fired slot Sun 2026-03-01 02:30 EST, offset 0 is the
        // fired slot (rejected as non-strict), offset 7 is the gap Sunday
        // (skipped), and offset 14 (Sun 2026-03-15 02:30 EDT == 06:30 UTC) must
        // resolve. An 8-day scan returned `None` and stopped the schedule forever.
        let pattern = SchedulePattern::Weekly(WeeklySchedule {
            weekdays: vec![crate::core::config::Weekday::Sunday],
            time: NaiveTime::from_hms_opt(2, 30, 0).unwrap(),
        });
        // Fired slot Sun 2026-03-01 02:30 EST (== 07:30 UTC).
        let after = utc(2026, 3, 1, 7, 30, 0);
        let next = next_run_at(&pattern, after, "America/New_York").unwrap();
        assert_eq!(next, utc(2026, 3, 15, 6, 30, 0));
    }

    #[test]
    fn hourly_dst_spring_forward_gap_not_disabled() {
        // C11: a sub-hour DST zone (Australia/Lord_Howe, +30min spring-forward on
        // 2025-10-05, local 02:00:00-02:29:59 nonexistent). An hourly schedule at
        // minute 15 must skip the nonexistent 02:15 and fire at 03:15, not stop.
        let pattern = SchedulePattern::Hourly(HourlySchedule {
            minute: 15,
            second: 0,
        });
        // 01:20 Lord Howe (pre-transition, +10:30) == 2025-10-04 14:50 UTC.
        let after = utc(2025, 10, 4, 14, 50, 0);
        let next = next_run_at(&pattern, after, "Australia/Lord_Howe").unwrap();
        // 03:15 Lord Howe (post-transition, +11:00) == 2025-10-04 16:15 UTC.
        assert_eq!(next, utc(2025, 10, 4, 16, 15, 0));
    }

    // --- equivalence with calendar patterns at second=0 ---

    fn equiv_base() -> DateTime<Utc> {
        utc(2026, 5, 31, 9, 13, 0)
    }

    #[test]
    fn cron_matches_hourly() {
        let cron = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![30])],
            hour: vec![CronNumericTerm::Every],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        });
        let other = SchedulePattern::Hourly(HourlySchedule {
            minute: 30,
            second: 0,
        });
        assert_eq!(
            next_run_at(&cron, equiv_base(), "UTC"),
            next_run_at(&other, equiv_base(), "UTC"),
        );
    }

    #[test]
    fn cron_matches_daily() {
        let cron = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![3])],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::EveryDay,
        });
        let other = SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(3, 0, 0).unwrap(),
        });
        assert_eq!(
            next_run_at(&cron, equiv_base(), "UTC"),
            next_run_at(&other, equiv_base(), "UTC"),
        );
    }

    #[test]
    fn cron_matches_weekly() {
        let cron = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![9])],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::ByWeekday {
                day_of_week: vec![CronEnumTerm::EnumValues {
                    values: vec![Weekday::Monday, Weekday::Friday],
                }],
            },
        });
        let other = SchedulePattern::Weekly(WeeklySchedule {
            weekdays: vec![Weekday::Monday, Weekday::Friday],
            time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
        });
        assert_eq!(
            next_run_at(&cron, equiv_base(), "UTC"),
            next_run_at(&other, equiv_base(), "UTC"),
        );
    }

    #[test]
    fn cron_matches_monthly() {
        // Day 15 exists in every month, so cron (no clamp) and monthly agree.
        let cron = SchedulePattern::Cron(CronSchedule {
            minute: vec![num_values(vec![0])],
            hour: vec![num_values(vec![0])],
            month: vec![CronEnumTerm::Every],
            day: DaySelector::ByMonthDay {
                day_of_month: vec![num_values(vec![15])],
            },
        });
        let other = SchedulePattern::Monthly(MonthlySchedule {
            day_of_month: 15,
            time: NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
        });
        assert_eq!(
            next_run_at(&cron, equiv_base(), "UTC"),
            next_run_at(&other, equiv_base(), "UTC"),
        );
    }

    /// One row of `calculator_vectors.json`.
    #[derive(serde::Deserialize)]
    struct PythonVector {
        name: String,
        pattern_json: String,
        timezone: String,
        after: DateTime<Utc>,
        next_run_at: DateTime<Utc>,
    }

    /// The vector table.
    #[derive(serde::Deserialize)]
    struct PythonVectors {
        vectors: Vec<PythonVector>,
    }

    /// Python is the specification of the calculator: for every pattern kind,
    /// for zones with daylight saving changes (the gap and the fold of
    /// Europe/Berlin and America/New_York) and for months without the day,
    /// the core gives the next run that Python's `calculate_next_run` gave
    /// (`calculator_vectors.json`; the Python test
    /// `clients/python/tests/unit/test_schedule_calculator_vectors.py` pins the same table).
    /// The pattern is read from Python's text, as the scheduler manifest
    /// gives it.
    #[test]
    fn each_python_vector_gives_python_s_next_run() {
        let table: PythonVectors = serde_json::from_str(include_str!("calculator_vectors.json"))
            .expect("the vector table parses");
        assert!(!table.vectors.is_empty(), "the vector table has rows");
        for vector in &table.vectors {
            let pattern: SchedulePattern = serde_json::from_str(&vector.pattern_json)
                .unwrap_or_else(|error| {
                    panic!("{}: the pattern text parses: {error}", vector.name)
                });
            pattern
                .validate()
                .unwrap_or_else(|broken| panic!("{}: the pattern is valid: {broken}", vector.name));
            assert_eq!(
                next_run_at(&pattern, vector.after, &vector.timezone),
                Some(vector.next_run_at),
                "{}",
                vector.name
            );
        }
    }

    #[test]
    fn fire_times_between_bounds_and_dst() {
        let daily = SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
        });
        let start = utc(2026, 3, 7, 14, 0, 0); // 09:00 EST
        let end = utc(2026, 3, 10, 13, 0, 0); // 09:00 EDT (exclusive)
        let times = fire_times_between(&daily, "America/New_York", start, end, 10).unwrap();
        assert_eq!(
            times,
            vec![
                utc(2026, 3, 7, 14, 0, 0),
                utc(2026, 3, 8, 13, 0, 0),
                utc(2026, 3, 9, 13, 0, 0),
            ]
        );

        // Limit bounds (1..=FIRE_TIMES_READ_MAXIMUM) and window order.
        assert!(matches!(
            fire_times_between(&daily, "UTC", start, end, 0),
            Err(FireTimesError::LimitOutOfRange { limit: 0 })
        ));
        assert!(matches!(
            fire_times_between(&daily, "UTC", start, end, FIRE_TIMES_READ_MAXIMUM + 1),
            Err(FireTimesError::LimitOutOfRange { .. })
        ));
        assert!(matches!(
            fire_times_between(&daily, "UTC", end, start, 5),
            Err(FireTimesError::EndBeforeStart { .. })
        ));
        assert!(fire_times_between(&daily, "UTC", start, start, 5)
            .unwrap()
            .is_empty());

        // Interval 1s and > 365 days both work cleanly.
        let one_sec = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(1),
        });
        let sec_times = fire_times_between(
            &one_sec,
            "UTC",
            utc(2026, 1, 1, 0, 0, 0),
            utc(2026, 1, 1, 0, 0, 4),
            10,
        )
        .unwrap();
        assert_eq!(sec_times.len(), 4);
        assert_eq!(sec_times[0], utc(2026, 1, 1, 0, 0, 0));
        assert_eq!(sec_times[3], utc(2026, 1, 1, 0, 0, 3));

        let long_interval = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(400 * 86_400),
        });
        let next_long = initial_next_fire_at(&long_interval, utc(2026, 1, 1, 0, 0, 0), "UTC")
            .unwrap()
            .unwrap();
        assert_eq!(
            next_long,
            utc(2026, 1, 1, 0, 0, 0) + chrono::Duration::days(400)
        );
    }

    #[test]
    fn the_fire_times_of_an_interval_count_from_the_anchor_of_the_schedule() {
        let every_seven_minutes = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(7 * 60),
        });
        let anchor = utc(2026, 1, 1, 12, 0, 0);
        let start = utc(2026, 1, 1, 12, 20, 0);
        let end = utc(2026, 1, 1, 12, 45, 0);
        // From the start of the call, the fire times would be 12:20, 12:27, ...
        let from_start = fire_times_between(&every_seven_minutes, "UTC", start, end, 10).unwrap();
        assert_eq!(from_start[0], utc(2026, 1, 1, 12, 20, 0));
        // From the anchor, they are 12:21, 12:28, 12:35 and 12:42.
        let from_anchor =
            fire_times_after_anchor(&every_seven_minutes, "UTC", anchor, (start, end), 10).unwrap();
        assert_eq!(
            from_anchor,
            vec![
                utc(2026, 1, 1, 12, 21, 0),
                utc(2026, 1, 1, 12, 28, 0),
                utc(2026, 1, 1, 12, 35, 0),
                utc(2026, 1, 1, 12, 42, 0),
            ]
        );
        // A start before the anchor starts at the anchor.
        let before = fire_times_after_anchor(
            &every_seven_minutes,
            "UTC",
            anchor,
            (utc(2026, 1, 1, 11, 0, 0), utc(2026, 1, 1, 12, 8, 0)),
            10,
        )
        .unwrap();
        assert_eq!(before, vec![anchor, utc(2026, 1, 1, 12, 7, 0)]);
        // Another pattern does not read the anchor.
        let daily = SchedulePattern::Daily(DailySchedule {
            time: NaiveTime::from_hms_opt(9, 0, 0).unwrap(),
        });
        assert_eq!(
            fire_times_after_anchor(&daily, "UTC", anchor, (start, end), 10).unwrap(),
            fire_times_between(&daily, "UTC", start, end, 10).unwrap()
        );
        assert!(matches!(
            fire_times_after_anchor(&every_seven_minutes, "UTC", anchor, (end, start), 10),
            Err(FireTimesError::EndBeforeStart { .. })
        ));
    }

    #[test]
    fn is_fire_time_of_pattern_validates_calendar_and_interval_slots() {
        let hourly = SchedulePattern::Hourly(HourlySchedule {
            minute: 15,
            second: 0,
        });
        assert!(is_fire_time_of_pattern(&hourly, "UTC", utc(2026, 5, 1, 10, 15, 0), None).unwrap());
        assert!(
            !is_fire_time_of_pattern(&hourly, "UTC", utc(2026, 5, 1, 10, 16, 0), None).unwrap()
        );
        // Sub-second timestamp is never a valid fire time.
        let subsec = utc(2026, 5, 1, 10, 15, 0) + chrono::Duration::milliseconds(500);
        assert!(!is_fire_time_of_pattern(&hourly, "UTC", subsec, None).unwrap());

        // Interval anchored alignment.
        let every_30 = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(30),
        });
        let anchor = utc(2026, 5, 1, 10, 0, 10);
        assert!(is_fire_time_of_pattern(
            &every_30,
            "UTC",
            utc(2026, 5, 1, 10, 0, 40),
            Some(anchor)
        )
        .unwrap());
        assert!(is_fire_time_of_pattern(
            &every_30,
            "UTC",
            utc(2026, 5, 1, 9, 59, 40),
            Some(anchor)
        )
        .unwrap());
        assert!(!is_fire_time_of_pattern(
            &every_30,
            "UTC",
            utc(2026, 5, 1, 10, 0, 25),
            Some(anchor)
        )
        .unwrap());
    }

    #[test]
    fn compute_due_slots_handles_large_catch_up_and_batching() {
        let one_sec = SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(1),
        });
        let start = utc(2026, 6, 1, 0, 0, 0);
        // 60,000 due slots (start..=start+59,999s), catch_up = 50_000, max_batch = 100.
        let db_now = start + chrono::Duration::seconds(59_999);
        let plan = compute_due_slots(&one_sec, "UTC", start, 50_000, db_now, 100)
            .unwrap()
            .unwrap();
        assert_eq!(plan.skipped, 10_000);
        assert_eq!(plan.slots_to_fire.len(), 100);
        assert_eq!(
            plan.slots_to_fire[0],
            start + chrono::Duration::seconds(10_000)
        );
        assert_eq!(
            plan.slots_to_fire[99],
            start + chrono::Duration::seconds(10_099)
        );
        assert_eq!(plan.next_fire_at, start + chrono::Duration::seconds(10_100));

        // Second batch continues cleanly with 0 additional skips.
        let plan2 = compute_due_slots(&one_sec, "UTC", plan.next_fire_at, 50_000, db_now, 100)
            .unwrap()
            .unwrap();
        assert_eq!(plan2.skipped, 0);
        assert_eq!(
            plan2.slots_to_fire[0],
            start + chrono::Duration::seconds(10_100)
        );
    }

    #[test]
    fn parse_schedule_pattern_supports_json_and_five_field_cron() {
        let json = canonical_pattern_text(&SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(1),
        }))
        .unwrap();
        assert_eq!(json, r#"{"kind":"interval","every":"PT1S"}"#);
        let parsed = parse_schedule_pattern(&json).unwrap();
        assert!(matches!(
            parsed,
            SchedulePattern::Interval(IntervalSchedule { every }) if every == Duration::from_secs(1)
        ));

        let cron = parse_schedule_pattern("15 */4 * * *").unwrap();
        assert_eq!(
            try_next_run_at(&cron, utc(2026, 7, 1, 4, 15, 0), "UTC").unwrap(),
            Some(utc(2026, 7, 1, 8, 15, 0))
        );
    }

    /// Ordinary expressions of 11 to 22 bytes whose stored form has more than
    /// 255 bytes.
    const EXPRESSIONS_WITH_A_LONG_STORED_FORM: [&str; 5] = [
        "0 0 1-7 * 1",
        "*/10 6-9,16-19 * * 1-5",
        "0 7 * 1-6,9-12 1-5",
        "0 22 * 11,12 5,6",
        "0 9 1,15 * 1-5",
    ];

    #[test]
    fn the_stored_form_of_an_ordinary_cron_expression_reads_back_as_the_same_pattern() {
        for expression in EXPRESSIONS_WITH_A_LONG_STORED_FORM {
            let pattern = parse_schedule_pattern(expression).expect(expression);
            let stored = canonical_pattern_text(&pattern).expect(expression);
            assert!(stored.len() > CRON_EXPRESSION_MAX_BYTES, "{stored}");
            assert_eq!(parse_schedule_pattern(&stored), Ok(pattern));
        }
    }

    /// The expression of [`CRON_EXPRESSION_MAX_BYTES`] bytes with the longest
    /// stored form: as many one-day ranges of the longest weekday name as fit.
    #[test]
    fn the_longest_stored_form_of_a_cron_expression_fits_its_bound() {
        let expression = format!("0 0 * * {}", ["3-3"; 62].join(","));
        assert_eq!(expression.len(), CRON_EXPRESSION_MAX_BYTES);
        let pattern = parse_schedule_pattern(&expression).expect("the bound is inclusive");
        let stored = canonical_pattern_text(&pattern).expect("the stored form fits");
        assert!(stored.len() < 5_000, "{} bytes", stored.len());
        assert_eq!(parse_schedule_pattern(&stored), Ok(pattern));
    }

    #[test]
    fn an_expression_and_a_stored_form_have_their_own_bounds() {
        let above = |actual_bytes, maximum| {
            Err(SchedulePatternTextError::LengthOutOfRange {
                actual_bytes,
                maximum,
            })
        };
        let expression = format!("0 0 * * *{}", " ".repeat(CRON_EXPRESSION_MAX_BYTES));
        assert_eq!(
            parse_schedule_pattern(&expression),
            above(expression.len(), CRON_EXPRESSION_MAX_BYTES)
        );
        assert_eq!(
            parse_schedule_pattern(""),
            above(0, CRON_EXPRESSION_MAX_BYTES)
        );
        let interval = r#"{"kind":"interval","every":"PT1S"}"#;
        let spaces = " ".repeat(STORED_PATTERN_MAX_BYTES - interval.len());
        assert!(parse_schedule_pattern(&format!("{interval}{spaces}")).is_ok());
        assert_eq!(
            parse_schedule_pattern(&format!("{interval}{spaces} ")),
            above(STORED_PATTERN_MAX_BYTES + 1, STORED_PATTERN_MAX_BYTES)
        );
    }

    /// The weekdays on which `0 0 * * <field>` fires, from Sunday
    /// 2026-06-07 to Saturday 2026-06-13, by their names in a crontab.
    fn weekdays_that_fire(field: &str) -> Vec<&'static str> {
        let pattern = parse_schedule_pattern(&format!("0 0 * * {field}"))
            .unwrap_or_else(|refused| panic!("{field}: {refused}"));
        let week = (utc(2026, 6, 7, 0, 0, 0), utc(2026, 6, 14, 0, 0, 0));
        fire_times_between(&pattern, "UTC", week.0, week.1, 7)
            .unwrap_or_else(|refused| panic!("{field}: {refused}"))
            .into_iter()
            .map(|at| match at.weekday() {
                chrono::Weekday::Sun => "sun",
                chrono::Weekday::Mon => "mon",
                chrono::Weekday::Tue => "tue",
                chrono::Weekday::Wed => "wed",
                chrono::Weekday::Thu => "thu",
                chrono::Weekday::Fri => "fri",
                chrono::Weekday::Sat => "sat",
            })
            .collect()
    }

    /// The weekday field counts as a crontab does: 0 is Sunday, 6 is
    /// Saturday, 7 is the Sunday that ends the week. A step counts from the
    /// start of its range, and `*` starts on Sunday.
    #[test]
    fn a_cron_weekday_field_counts_from_sunday_and_ends_on_the_sunday_seven() {
        let every_day = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
        let cases: [(&str, &[&str]); 18] = [
            ("*/2", &["sun", "tue", "thu", "sat"]),
            ("*/3", &["sun", "wed", "sat"]),
            ("*/1", &every_day),
            ("0-4", &["sun", "mon", "tue", "wed", "thu"]),
            ("sun-thu", &["sun", "mon", "tue", "wed", "thu"]),
            ("0-6", &every_day),
            ("0-6/2", &["sun", "tue", "thu", "sat"]),
            ("0-7", &every_day),
            ("0-7/3", &["sun", "wed", "sat"]),
            ("1-7", &every_day),
            ("1-7/2", &["sun", "mon", "wed", "fri"]),
            ("1-5", &["mon", "tue", "wed", "thu", "fri"]),
            ("1-5/2", &["mon", "wed", "fri"]),
            ("5-7", &["sun", "fri", "sat"]),
            ("sat-sun", &["sun", "sat"]),
            ("sun-sun", &["sun"]),
            ("7", &["sun"]),
            ("0,3", &["sun", "wed"]),
        ];
        for (field, expected) in cases {
            assert_eq!(weekdays_that_fire(field), expected, "{field}");
        }
    }

    #[test]
    fn a_cron_weekday_range_that_ends_before_it_starts_is_refused() {
        for field in ["fri-mon", "5-1", "6-2"] {
            let refused = parse_schedule_pattern(&format!("0 0 * * {field}"));
            assert!(
                matches!(&refused, Err(SchedulePatternTextError::Invalid { reason }) if reason.contains("wrap-around")),
                "{field}: {refused:?}"
            );
        }
    }

    /// The first fire time of `fields` after `after`, with every wall-clock
    /// time of each day judged from midnight on: the plain reading of the rule.
    fn next_cron_from_midnight(
        fields: &CronFields,
        after: DateTime<Utc>,
        tz: Tz,
    ) -> Option<DateTime<Utc>> {
        let first_date = after.with_timezone(&tz).date_naive();
        for day_offset in 0..366 {
            let date = first_date + chrono::Duration::days(day_offset);
            if (fields.months & (1_u16 << date.month())) == 0 || !fields.day.matches(date) {
                continue;
            }
            let mut remaining_hours = fields.hours;
            while remaining_hours != 0 {
                let hour = remaining_hours.trailing_zeros();
                remaining_hours &= remaining_hours - 1;
                let mut remaining_minutes = fields.minutes;
                while remaining_minutes != 0 {
                    let minute = remaining_minutes.trailing_zeros();
                    remaining_minutes &= remaining_minutes - 1;
                    let instant = date
                        .and_hms_opt(hour, minute, 0)
                        .and_then(|naive| tz.from_local_datetime(&naive).earliest())
                        .map(|instant| instant.with_timezone(&Utc))
                        .filter(|instant| *instant > after);
                    if instant.is_some() {
                        return instant;
                    }
                }
            }
        }
        None
    }

    /// Each start is some hours before a clock change of its zone. The reads
    /// start at every third minute over five hours, so also inside both passes
    /// of the hour that a change repeats.
    #[test]
    fn a_cron_read_around_a_clock_change_gives_the_fire_time_of_the_plain_reading() {
        let before_a_change = [
            ("Europe/Berlin", utc(2026, 3, 28, 22, 0, 17)),
            ("Europe/Berlin", utc(2026, 10, 24, 22, 0, 17)),
            ("America/New_York", utc(2026, 11, 1, 3, 0, 17)),
            ("Australia/Lord_Howe", utc(2026, 4, 4, 13, 0, 17)),
        ];
        let texts = [
            "* * * * *",
            "*/20 1-3 * * *",
            "30 2 * * 0",
            "5,50 */2 * * *",
        ];
        for text in texts {
            let pattern = parse_schedule_pattern(text).expect("a cron text");
            let SchedulePattern::Cron(cron) = &pattern else {
                panic!("{text} is a cron pattern");
            };
            let fields = CronFields::of(cron);
            for (zone, start) in before_a_change {
                let tz = parse_timezone(zone).expect("a zone");
                for step in 0..100 {
                    let after = start + chrono::Duration::minutes(3 * step);
                    assert_eq!(
                        next_run_at_tz(&pattern, after, tz),
                        next_cron_from_midnight(&fields, after, tz),
                        "{text} in {zone} after {after}"
                    );
                }
            }
        }
    }

    /// The plan of a schedule reads each missed fire time inside the fire
    /// transaction, which holds the state row of the schedule and ends at the
    /// pool timeout (30 seconds by default). A schedule of each minute that
    /// missed thirty days still plans in half of that time.
    #[test]
    fn the_plan_of_thirty_days_of_missed_minutes_fits_in_its_fire_transaction() {
        let half_of_the_transaction = Duration::from_secs(15);
        let from = utc(2026, 1, 1, 0, 0, 0);
        let db_now = from + chrono::Duration::days(30);
        let (planned, answer) = std::sync::mpsc::channel();
        // A thread of its own: the test ends at its limit and not with the plan.
        let _planner = std::thread::spawn(move || {
            let each_minute = parse_schedule_pattern("* * * * *").expect("a cron text");
            let plan = compute_due_slots(&each_minute, "Europe/Berlin", from, 1, db_now, 32);
            let _received = planned.send(plan);
        });
        let plan = answer
            .recv_timeout(half_of_the_transaction)
            .expect("the plan is ready in half of the time of its transaction")
            .expect("a zone")
            .expect("due fire times");
        assert_eq!(plan.skipped, 30 * 24 * 60);
        assert_eq!(
            plan.slots_to_fire,
            vec![db_now],
            "the newest missed fire time fires"
        );
        assert_eq!(plan.next_fire_at, db_now + chrono::Duration::minutes(1));
    }

    /// A window that ends before it starts and an interval whose fire times
    /// overflow from the anchor are two causes: two codes.
    #[test]
    fn a_window_that_ends_before_it_starts_and_an_overflowing_anchor_answer_two_codes() {
        let start = Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        assert_eq!(
            FireTimesError::EndBeforeStart { start, end }.invalid_call_code(),
            InvalidCallCode::WindowEndsBeforeStart
        );
        assert_eq!(
            FireTimesError::AnchorOutOfRange { anchor: end, start }.invalid_call_code(),
            InvalidCallCode::DurationOutOfRange
        );
    }

    /// Exact-count test: `CronFields` stores all 5 cron fields in 24-byte
    /// `Copy` bitmasks and evaluates 100 cron patterns with 0 heap allocations.
    #[test]
    fn cron_fields_bitmasks_evaluate_100_times_with_zero_heap_allocs() {
        use crate::model_test_support::allocator::alloc_count_of_this_thread;

        assert!(std::mem::size_of::<CronFields>() <= 24);
        let SchedulePattern::Cron(cron) =
            parse_schedule_pattern("*/15 9-17 1,15 1-12 1-5").expect("valid cron")
        else {
            panic!("expected cron pattern");
        };
        let tz: Tz = "Europe/Berlin".parse().expect("valid timezone");
        let start = utc(2026, 3, 1, 8, 30, 0).with_timezone(&tz);

        let before = alloc_count_of_this_thread();
        let mut cur = start;
        for _ in 0..100 {
            let fields = CronFields::of(&cron);
            let next = fields.next_after(cur, tz).expect("next fire");
            cur = next.with_timezone(&tz);
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "100 CronFields::of + next_after evaluations must make 0 heap allocs (was 600-700), got {allocs}"
        );
    }
}
