//! `parse_schedule_pattern`: no panic, a parsed pattern serializes and parses
//! back to the same pattern, and a fire-time window computes without panic.

use chrono::{DateTime, Duration, Utc};
use perennial_core::definitions::{
    fire_times_between, parse_schedule_pattern, SchedulePatternTextError,
};

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "cron",
    check,
    tokens: &[
        b"* * * * *",
        b"*/15 9-17 * * mon-fri",
        b"0 0 1 1 *",
        b"15 */4 * * *",
        b"{\"kind\":\"interval\",\"every\":\"PT30S\"}",
        b"{\"kind\":\"hourly\",\"minute\":15,\"second\":0}",
        b"{\"kind\":\"daily\",\"time\":\"09:00:00\"}",
        b"{\"kind\":\"weekly\",\"weekdays\":[\"monday\"],\"time\":\"09:30:00\"}",
        b"{\"kind\":\"monthly\",\"day_of_month\":15,\"time\":\"08:00:00\"}",
        b"{\"kind\":\"cron\",\"minute\":[{\"kind\":\"every\"}],\"hour\":[{\"kind\":\"every\"}],\"month\":[{\"kind\":\"every\"}],\"day\":{\"kind\":\"every_day\"}}",
        b"PT0S",
        b"P1DT2H30M15S",
        b"*/",
        b",",
        b"-",
        b"P",
        b"T",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Ok(text) = std::str::from_utf8(data) else {
        return Outcome::Refused(0);
    };
    match parse_schedule_pattern(text) {
        Err(_) => Outcome::Refused(1),
        Ok(pattern) => {
            let canonical = serde_json::to_string(&pattern).unwrap_or_else(|error| {
                panic!("cron: a parsed pattern does not serialize: {error}")
            });
            let canonical_tag = match parse_schedule_pattern(&canonical) {
                Ok(again) => {
                    if again != pattern {
                        panic!("cron: the round trip changed the pattern");
                    }
                    0
                }
                Err(SchedulePatternTextError::LengthOutOfRange { .. }) => 1,
                Err(other) => panic!("cron: the serialized pattern does not parse: {other}"),
            };
            let start = DateTime::<Utc>::from_timestamp(1_700_000_000, 0)
                .expect("the fixed timestamp is in range");
            let end = start + Duration::days(2);
            let _ = fire_times_between(&pattern, "UTC", start, end, 64);
            Outcome::Accepted(canonical_tag)
        }
    }
}
