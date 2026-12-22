//! The five fields of a cron pattern as crontab text: its stored form.
//!
//! [`parse_schedule_pattern`](super::calculator::parse_schedule_pattern) reads
//! the text back into a pattern with the same fire times. A parsed expression
//! gets a text that is not longer than the declared one, so each expression in
//! the bound of the declared text has a stored form.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::config::schedule::CronOrdinal;
use crate::core::config::{CronEnumTerm, CronNumericTerm, CronSchedule, DaySelector};

/// A field that restricts nothing.
const EVERY: &str = "*";
/// Every value of a field, in a form that the day rule of a crontab reads as a
/// restriction: beside another day field, `*` restricts nothing.
const EVERY_STEP: &str = "*/1";

/// The five fields of `cron`, or `None` for a pattern that no crontab text can
/// say: a fire when the day of the month and the weekday both match. Pure.
pub(super) fn crontab_text(cron: &CronSchedule) -> Option<String> {
    let (day_of_month, day_of_week) = match &cron.day {
        DaySelector::EveryDay => (EVERY.to_owned(), EVERY.to_owned()),
        DaySelector::ByMonthDay { day_of_month } => (numeric_field(day_of_month), EVERY.to_owned()),
        DaySelector::ByWeekday { day_of_week } => (EVERY.to_owned(), enum_field(day_of_week)),
        DaySelector::EitherDay {
            day_of_month,
            day_of_week,
        } => (
            restricting(numeric_field(day_of_month)),
            restricting(enum_field(day_of_week)),
        ),
        DaySelector::BothDays { .. } => return None,
    };
    let minute = numeric_field(&cron.minute);
    let hour = numeric_field(&cron.hour);
    let month = enum_field(&cron.month);
    Some(format!(
        "{minute} {hour} {day_of_month} {month} {day_of_week}"
    ))
}

/// `field` as a day field that counts as a restriction. Pure.
fn restricting(field: String) -> String {
    match field.as_str() {
        EVERY => EVERY_STEP.to_owned(),
        _ => field,
    }
}

fn numeric_field(terms: &[CronNumericTerm]) -> String {
    let texts: Vec<String> = terms
        .iter()
        .map(|term| match term {
            CronNumericTerm::Every => EVERY.to_owned(),
            CronNumericTerm::Step { step } => format!("*/{step}"),
            CronNumericTerm::Values { values } => comma_list(values.iter().copied()),
            CronNumericTerm::Range { start, end, step } => range_text(*start, *end, *step),
        })
        .collect();
    texts.join(",")
}

fn enum_field<T: CronOrdinal>(terms: &[CronEnumTerm<T>]) -> String {
    let texts: Vec<String> = terms
        .iter()
        .map(|term| match term {
            CronEnumTerm::Every => EVERY.to_owned(),
            CronEnumTerm::EnumStep { step } => format!("*/{step}"),
            CronEnumTerm::EnumValues { values } => {
                comma_list(values.iter().map(|value| value.cron_ordinal()))
            }
            CronEnumTerm::EnumRange { start, end, step } => range_text(
                start.cron_ordinal(),
                end.ordinal_as_range_end(*start),
                *step,
            ),
        })
        .collect();
    texts.join(",")
}

fn comma_list(numbers: impl Iterator<Item = i64>) -> String {
    let texts: Vec<String> = numbers.map(|number| number.to_string()).collect();
    texts.join(",")
}

fn range_text(start: i64, end: i64, step: u32) -> String {
    match step {
        1 => format!("{start}-{end}"),
        _ => format!("{start}-{end}/{step}"),
    }
}

#[cfg(test)]
mod tests {
    use super::super::calculator::{canonical_pattern_text, parse_schedule_pattern};
    use super::*;
    use crate::core::config::{SchedulePattern, Weekday};

    fn stored(pattern: &SchedulePattern) -> String {
        canonical_pattern_text(pattern).expect("a stored form")
    }

    #[test]
    fn a_cron_expression_is_stored_as_its_five_fields_and_reads_back_as_the_same_pattern() {
        for (declared, expected) in [
            ("0 9 1,15 * 1-5", "0 9 1,15 * 1-5"),
            ("0 0 1 1-3,9-12 *", "0 0 1 1-3,9-12 *"),
            ("0 9-12,14-17 * * 1-5", "0 9-12,14-17 * * 1-5"),
            (
                "0,15,30,45 9-17 * * mon,tue,wed,thu,fri",
                "0,15,30,45 9-17 * * 1,2,3,4,5",
            ),
            ("*/5  8-18/2 * jan-mar sat-sun", "*/5 8-18/2 * 1-3 6-7"),
            ("5,*/20 0 */10 * 0-7", "*/20,5 0 */10 * */1"),
            ("0 0 * * sun", "0 0 * * 0"),
        ] {
            let pattern = parse_schedule_pattern(declared).expect(declared);
            let text = stored(&pattern);
            assert_eq!(text, expected, "{declared}");
            assert_eq!(
                parse_schedule_pattern(&text).expect("the stored form reads"),
                pattern,
                "{declared}"
            );
        }
    }

    /// The bound of the page counts the bytes of the declared expression.
    #[test]
    fn an_expression_of_the_most_bytes_has_a_stored_form() {
        let minutes: Vec<String> = (0..60).map(|minute| minute.to_string()).collect();
        let list = minutes.join(",");
        let hours = "0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23";
        let text = format!("{list} {hours} * * *");
        assert!(text.len() <= 255, "{}", text.len());
        let pattern = parse_schedule_pattern(&text).expect("a pattern");
        assert_eq!(stored(&pattern), text);
    }

    /// Beside another day field, a `*` restricts nothing: the fire days of
    /// "every day of the month, or a Friday" are all days, not the Fridays.
    #[test]
    fn a_day_field_with_every_value_beside_a_weekday_keeps_its_fire_days() {
        let every = parse_schedule_pattern("0 0 * * *").expect("a pattern");
        let SchedulePattern::Cron(mut cron) = every else {
            panic!("a cron text gives a cron pattern");
        };
        cron.day = DaySelector::EitherDay {
            day_of_month: vec![CronNumericTerm::Every],
            day_of_week: vec![CronEnumTerm::EnumValues {
                values: vec![Weekday::Friday],
            }],
        };
        assert_eq!(stored(&SchedulePattern::Cron(cron)), "0 0 */1 * 5");
    }

    /// No crontab text says "the 13th when it is a Friday": this pattern keeps
    /// its document.
    #[test]
    fn a_pattern_that_needs_both_days_is_stored_as_its_document() {
        let either = parse_schedule_pattern("0 0 13 * 5").expect("a pattern");
        let SchedulePattern::Cron(mut cron) = either else {
            panic!("a cron text gives a cron pattern");
        };
        cron.day = DaySelector::BothDays {
            day_of_month: vec![CronNumericTerm::Values { values: vec![13] }],
            day_of_week: vec![CronEnumTerm::EnumValues {
                values: vec![Weekday::Friday],
            }],
        };
        assert_eq!(crontab_text(&cron), None);
    }
}
