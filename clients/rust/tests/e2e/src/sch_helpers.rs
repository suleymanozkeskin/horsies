//! Helpers of the schedule scenarios (SCH-01, SCH-02): the fire history, the refused-fire check, the catch-up block
//! check, database time and the canonical fire-time key.

use std::time::Duration;

use chrono::{DateTime, Timelike, Utc};
use horsies::{
    Client, Fire, FireRefusalCode, PageRequest, Timestamp, WorkflowRef, WorkflowRunFacts,
    WorkflowRunId,
};

use crate::harness::wait_until;
use crate::invariants;
use crate::liveness::STEP_BOUND;

/// One text for a fire time: UTC with microseconds, independent of the time zone of the source.
pub fn datetime_key(at: Timestamp) -> String {
    at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// The canonical text of an effect key that is a stored fire-time text.
pub fn canonical_key(text: &str) -> String {
    match DateTime::parse_from_rfc3339(text) {
        Ok(parsed) => datetime_key(parsed.with_timezone(&Utc)),
        Err(cause) => panic!("the effect key {text:?} is not an RFC 3339 time: {cause}"),
    }
}

/// The time of a fire entry.
pub fn fire_time(entry: &Fire) -> Timestamp {
    match entry {
        Fire::Fired { fire_time, .. } => *fire_time,
        Fire::Refused(refused) => refused.fire_time,
    }
}

/// The fire that a schedule made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FiredFire {
    pub fire_time: Timestamp,
    pub run: horsies::RunId,
    pub skipped_before: u32,
}

/// The fire history of a schedule, oldest first.
pub async fn history_of(app: &Client, name: &str) -> Vec<Fire> {
    let mut entries = Vec::new();
    let mut page = PageRequest::first(invariants::PAGE_SIZE);
    for _ in 0..invariants::PAGE_BOUND {
        let found = match app.schedules().fires(name, None, None, page).await {
            Ok(found) => found,
            Err(reason) => panic!("the fires of {name}: {reason}"),
        };
        entries.extend(found.items);
        match found.next_page {
            None => {
                entries.sort_by_key(fire_time);
                return entries;
            }
            Some(cursor) => page = PageRequest::after(cursor, invariants::PAGE_SIZE),
        }
    }
    panic!(
        "{name}: more than {} pages of fires",
        invariants::PAGE_BOUND
    )
}

/// The fires of a schedule that made a run; a refusal whose code is not in `allowed` fails the read.
pub async fn fires_of(app: &Client, name: &str, allowed: &[FireRefusalCode]) -> Vec<FiredFire> {
    let entries = history_of(app, name).await;
    let mut fired = Vec::new();
    for entry in entries {
        match entry {
            Fire::Refused(refused) => assert!(
                allowed.contains(&refused.code),
                "{name}: a fire refused {:?} at {}",
                refused.code,
                refused.fire_time
            ),
            Fire::Fired {
                fire_time,
                run,
                skipped_before,
            } => fired.push(FiredFire {
                fire_time,
                run,
                skipped_before,
            }),
        }
    }
    fired
}

/// Wait until `name` made `count` fires (under `allowed` refusals); gives them.
pub async fn wait_fires(
    app: &Client,
    name: &str,
    count: usize,
    allowed: &[FireRefusalCode],
) -> Vec<FiredFire> {
    wait_until(
        async || {
            let fires = fires_of(app, name, allowed).await;
            (fires.len() >= count).then_some(fires)
        },
        STEP_BOUND,
        &format!("{count} fires of {name}"),
    )
    .await
}

/// The database time.
pub async fn database_time(app: &Client) -> Timestamp {
    app.ops().database_time().await.expect("database time")
}

/// Wait until the database clock advanced by `span`; gives the time read at the end.
pub async fn pass_database_time(app: &Client, span: chrono::Duration, what: &str) -> Timestamp {
    let until = database_time(app).await + span;
    let bound = Duration::from_secs(
        u64::try_from(span.num_seconds().max(0)).unwrap_or(0) + STEP_BOUND.as_secs(),
    );
    wait_until(
        async || {
            let now = app.ops().database_time().await.ok()?;
            (now >= until).then_some(now)
        },
        bound,
        what,
    )
    .await
}

/// The fires that follow a pause or a downtime: the newest `catch_up` missed fire times of the first check in one
/// pass, oldest first, as consecutive fire times; the older ones are skipped and counted in `skipped_before` of
/// the first fire. A later fire is a regular one, made a step later.
pub async fn check_catch_up<W>(
    app: &Client,
    target_ref: fn(WorkflowRunId) -> W,
    fires_after: &[FiredFire],
    last_before: Timestamp,
    step: chrono::Duration,
    catch_up: usize,
    subject: &str,
) where
    W: WorkflowRef<Facts = WorkflowRunFacts>,
{
    assert!(
        fires_after.len() >= catch_up,
        "{subject}: {} fires after {last_before}, catch-up {catch_up}",
        fires_after.len()
    );
    let mut made_at: Vec<Timestamp> = Vec::new();
    for fire in fires_after {
        let id = match &fire.run {
            horsies::RunId::Workflow(id) => id.clone(),
            horsies::RunId::Task(id) => panic!("{subject}: a fired run of a task schedule: {id}"),
        };
        let target = target_ref(id);
        let state = app.state(&target).await.expect("the fired run state");
        made_at.push(state.started_at);
    }
    // A regular fire can follow within milliseconds of one step, so the due time tells the two apart, not the gap.
    let block_len = fires_after
        .iter()
        .filter(|fire| fire.fire_time <= made_at[0])
        .count();
    assert_eq!(
        block_len, catch_up,
        "{subject}: {block_len} fires due at the first pass, catch-up {catch_up}: {fires_after:?}"
    );
    assert!(
        made_at[block_len - 1] - made_at[0] < step / 2,
        "{subject}: the catch-up fires were not made in one pass: {made_at:?}"
    );
    let times: Vec<Timestamp> = fires_after[..block_len]
        .iter()
        .map(|fire| fire.fire_time)
        .collect();
    for pair in times.windows(2) {
        assert_eq!(
            pair[1] - pair[0],
            step,
            "{subject}: the catch-up fire times {times:?} are not consecutive by {step}"
        );
    }
    // The block holds the newest missed fire times: the first regular fire is one step after it.
    let regular = fires_after
        .get(block_len)
        .unwrap_or_else(|| panic!("{subject}: no regular fire follows the block: {fires_after:?}"));
    // guarantee: SC9
    assert_eq!(
        regular.fire_time - times[block_len - 1],
        step,
        "{subject}: gap after the catch-up block: {fires_after:?}"
    );
    let step_us = step.num_microseconds().expect("a positive step");
    let diff_us = (times[0] - last_before).num_microseconds().expect("a diff");
    let missed_before_block = diff_us / step_us - 1;
    assert!(
        missed_before_block >= 1,
        "{subject}: the first catch-up fire {} follows {last_before}: nothing skipped",
        times[0]
    );
    // Oldest first: the first run that the catch-up makes records the skipped count, so it is the oldest fire.
    // guarantee: SC9
    assert_eq!(
        i64::from(fires_after[0].skipped_before),
        missed_before_block,
        "{subject}: skipped_before {}, the {missed_before_block} due fire times older than {}",
        fires_after[0].skipped_before,
        times[0]
    );
    for fire in &fires_after[1..block_len] {
        assert_eq!(fire.skipped_before, 0, "{subject}: {fires_after:?}");
    }
}

/// The truncation of a timestamp to whole seconds (the `replace(microsecond=0)` of a manual fire time).
pub fn without_micros(at: Timestamp) -> Timestamp {
    at - chrono::Duration::microseconds(i64::from(at.nanosecond() / 1_000))
}
