//! Live PostgreSQL tests of a fire time whose id range does not take its run.
//!
//! The id of a run holds its fire time, so a run is written into the id range
//! of the day of its fire time. A fire time of a day that is over gets this range
//! back, by the scheduler and by a fire by hand: a closed range opens again, and a
//! missing one is made. A range that retention purges stays as it is: the fire
//! time is refused with `ID_RANGE_CLOSED`, and the schedule goes on with its newer
//! fire times. Only a fire time whose range is not open yet waits for it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::*;
use crate::broker::partition_maintenance::{close_eligible_ranges, ensure_partition_coverage};
use crate::history::commands::{CloseOptions, CoverageOptions};
use crate::history::identity::uuid7::mint_workflow_id;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::config::IntervalSchedule;
use perennial_core_model::core::declarations::WorkflowForm;

const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3_600);
const DAY: Duration = Duration::from_secs(86_400);

fn every(length: Duration) -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule { every: length })
}

fn days(count: i64) -> ChronoDuration {
    ChronoDuration::days(count)
}

/// Moves the clock to noon (UTC) of the next day, so that no step of a test
/// comes near the end of a day, and makes the id ranges of that day and of the
/// three days after it.
async fn at_noon(fx: &TaskSendFixture) {
    let now = fx.db_now().await;
    let noon = (now.date_naive() + chrono::Days::new(1))
        .and_hms_opt(12, 0, 0)
        .expect("a noon")
        .and_utc();
    let ahead = (noon - now).to_std().expect("the next noon is ahead");
    let _noon = fx.advance_clock(ahead).await;
    fx.ensure_coverage_now().await;
}

/// The partition maintenance of a worker: the ranges of today and of the next
/// days are made, and the ranges of the days that are over are closed.
async fn maintain_partitions(fx: &TaskSendFixture) {
    fx.ensure_coverage_now().await;
    let closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close the ranges of the days that are over");
    assert!(closed.failures.is_empty(), "{:?}", closed.failures);
}

/// A data schedule that sends `plain_task` once a day from now on: its id and
/// its first fire time, a day from now.
async fn daily(
    fx: &TaskSendFixture,
    name: &str,
    retention_class_id: i16,
    catch_up: i32,
) -> (i32, DateTime<Utc>) {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a daily schedule".to_owned(),
        pattern: every(DAY),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id,
        catch_up,
    };
    match create_data_schedule(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("create")
    {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id,
            next_fire_at,
            ..
        } => (schedule_name_id, next_fire_at),
        other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
        | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
            panic!("expected a new schedule, got {other:?}")
        }
    }
}

/// What one fire transaction of the scheduler did: each fire time that it
/// decided, the next fire time, and whether more fire times are due.
async fn fire(pool: &CorePool, schedule: i32) -> (Vec<FireSlotOutcome>, DateTime<Utc>, bool) {
    match fire_schedule_slot(pool, StatementLog::Off, None, schedule, 32)
        .await
        .expect("a fire transaction")
    {
        FireScheduleSlotOutcome::Processed {
            slots,
            next_fire_at,
            has_more_due,
            ..
        } => (slots, next_fire_at, has_more_due),
        other @ (FireScheduleSlotOutcome::NotFoundOrRemoved
        | FireScheduleSlotOutcome::NotDueYet { .. }
        | FireScheduleSlotOutcome::Paused { .. }) => {
            panic!("expected a processed fire, got {other:?}")
        }
    }
}

/// The fire time that a fire refused because its day is over, with the fire
/// times skipped before it.
fn refused_as_closed(slot: &FireSlotOutcome) -> Option<(DateTime<Utc>, i32)> {
    match slot {
        FireSlotOutcome::Refused {
            fire_time,
            cause: ScheduleRefusalCause::IdRangeClosed,
            skipped_before,
            ..
        } => Some((*fire_time, *skipped_before)),
        FireSlotOutcome::Refused { .. }
        | FireSlotOutcome::Fired { .. }
        | FireSlotOutcome::AlreadyFired { .. }
        | FireSlotOutcome::Deferred { .. } => None,
    }
}

/// The fire time that a fire made a run for.
fn fired_at(slot: &FireSlotOutcome) -> Option<DateTime<Utc>> {
    match slot {
        FireSlotOutcome::Fired { fire_time, .. } => Some(*fire_time),
        FireSlotOutcome::Refused { .. }
        | FireSlotOutcome::AlreadyFired { .. }
        | FireSlotOutcome::Deferred { .. } => None,
    }
}

/// The refused-fire rows of `schedule`: fire time, cause code and the fire
/// times skipped before it, oldest first.
async fn refusal_rows(fx: &TaskSendFixture, schedule: i32) -> Vec<(DateTime<Utc>, i16, i32)> {
    sql::query_as(
        "SELECT fire_time, refusal_cause, skipped_before \
         FROM perennial.perennial_schedule_fire_refusals \
         WHERE schedule_name_id = $1 ORDER BY fire_time",
    )
    .bind(schedule)
    .fetch_all(&fx.pool)
    .await
    .expect("read the refused fires")
}

/// The refused-fire events that wait in the feed.
async fn refused_fire_events(fx: &TaskSendFixture) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_feed_pending WHERE substring(events FROM 1 FOR 2) = $1",
    )
    .bind(FEED_EVENT_SCHEDULE_FIRE_REFUSED.to_be_bytes().to_vec())
    .fetch_one(&fx.pool)
    .await
    .expect("count the refused-fire events")
}

#[tokio::test]
async fn a_missed_fire_time_of_a_closed_day_opens_the_day_again_and_fires() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "closed.day", fx.period_14d_class, 2).await;
    let _now = fx.advance_clock(2 * DAY + MINUTE).await;
    maintain_partitions(&fx).await;

    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;

    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(first), Some(first + days(1))], "{slots:?}");
    assert_eq!((next_fire_at, has_more_due), (first + days(2), false));
    assert!(refusal_rows(&fx, schedule).await.is_empty());
}

/// Retention began to purge the range that holds `at`: the run of a fire time in
/// it can be gone.
async fn purge_began(fx: &TaskSendFixture, at: DateTime<Utc>) {
    let marked = sql::query(
        "UPDATE perennial.perennial_partition_ranges SET purged_at = perennial.perennial_now() \
         WHERE retention_class_id = $1 AND perennial.perennial_uuid_time(lower_id) <= $2 \
           AND perennial.perennial_uuid_time(upper_id) > $2 AND state = 2",
    )
    .bind(fx.period_14d_class)
    .bind(at)
    .execute(&fx.pool)
    .await
    .expect("mark the range of the day");
    assert_eq!(marked.rows_affected(), 1);
}

#[tokio::test]
async fn a_missed_fire_time_of_a_purged_day_is_refused_and_the_newer_fire_time_fires() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "closed.day", fx.period_14d_class, 2).await;
    let _now = fx.advance_clock(2 * DAY + MINUTE).await;
    maintain_partitions(&fx).await;
    purge_began(&fx, first).await;

    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;

    let [closed_day, today] = slots.as_slice() else {
        panic!("expected the fire time of the closed day and that of today, got {slots:?}")
    };
    assert_eq!(refused_as_closed(closed_day), Some((first, 0)), "{slots:?}");
    assert_eq!(fired_at(today), Some(first + days(1)), "{slots:?}");
    assert_eq!((next_fire_at, has_more_due), (first + days(2), false));
    assert_eq!(refusal_rows(&fx, schedule).await, vec![(first, 1, 0)]);
    assert_eq!(refused_fire_events(&fx).await, 1);
    let listed = list_fires(
        &fx.core,
        StatementLog::Off,
        &ScheduleFiresPageRequest::first("closed.day", 10).expect("a page size"),
    )
    .await
    .expect("list the fires");
    assert!(
        matches!(
            listed.entries.as_slice(),
            [
                ScheduleFireEntry {
                    kind: ScheduleFireEntryKind::FiredTaskRun { .. },
                    ..
                },
                ScheduleFireEntry {
                    kind: ScheduleFireEntryKind::Refused {
                        cause: ScheduleRefusalCause::IdRangeClosed,
                        ..
                    },
                    ..
                }
            ]
        ),
        "{listed:?}"
    );
}

/// Makes the id range of today and no other one.
async fn make_the_range_of_today(fx: &TaskSendFixture) {
    let today = fx.db_now().await.date_naive();
    let only_today = CoverageOptions {
        explicit_dates: Some((today, today)),
        ..CoverageOptions::default()
    };
    let made = ensure_partition_coverage(&fx.core, StatementLog::Off, &only_today)
        .await
        .expect("make the range of today");
    assert!(made.failures.is_empty(), "{:?}", made.failures);
}

/// All workers stopped for five days, and no id range was made for the days
/// between.
#[tokio::test]
async fn a_missed_fire_time_of_a_day_that_never_got_a_range_gets_one_and_fires() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "stopped.days", fx.period_14d_class, 2).await;
    let _now = fx.advance_clock(5 * DAY + MINUTE).await;
    make_the_range_of_today(&fx).await;

    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;

    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(
        times,
        vec![Some(first + days(3)), Some(first + days(4))],
        "the two newest missed fire times: {slots:?}"
    );
    assert_eq!((next_fire_at, has_more_due), (first + days(5), false));
    assert!(refusal_rows(&fx, schedule).await.is_empty());
}

#[tokio::test]
async fn a_daily_schedule_that_is_resumed_after_its_fire_day_ended_fires_the_missed_time() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "paused.day", fx.period_14d_class, 1).await;
    let pause = PauseScheduleRequest {
        name: "paused.day".to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a holiday".to_owned(),
    };
    let _paused = pause_schedule(&fx.core, StatementLog::Off, &pause)
        .await
        .expect("pause");
    let _now = fx.advance_clock(DAY + 13 * HOUR).await;
    maintain_partitions(&fx).await;
    let resume = ResumeScheduleRequest {
        name: "paused.day".to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "the holiday is over".to_owned(),
    };
    let _resumed = resume_schedule(&fx.core, StatementLog::Off, &resume)
        .await
        .expect("resume");

    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(first)], "the one fire time of the pause");
    assert_eq!((next_fire_at, has_more_due), (first + days(1), false));

    let _now = fx.advance_clock(11 * HOUR + MINUTE).await;
    let (slots, _, _) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(first + days(1))], "{slots:?}");
}

/// The days from the day of the clock to an odd day since the epoch, at least
/// `least`.
async fn days_to_an_odd_day(fx: &TaskSendFixture, least: u32) -> u32 {
    let today = fx.db_now().await.date_naive();
    let since_epoch = today
        .signed_duration_since(DateTime::<Utc>::UNIX_EPOCH.date_naive())
        .num_days();
    match (since_epoch + i64::from(least)) % 2 {
        1 => least,
        _ => least + 1,
    }
}

/// The 30-day class has leaves of two days that start on an even day since the
/// epoch, so on an odd day the range of today is also the range of yesterday.
#[tokio::test]
async fn a_missed_fire_time_of_yesterday_waits_when_the_range_of_today_will_hold_it() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, _first) = daily(&fx, "wide.leaf", fx.period_30d_class, 2).await;
    // The ranges that exist end eight days from now at the latest.
    let stopped_days = days_to_an_odd_day(&fx, 8).await;
    let now = fx.advance_clock(stopped_days * DAY + MINUTE).await;

    let (slots, _, has_more_due) = fire(&fx.core, schedule).await;
    let [FireSlotOutcome::Deferred {
        fire_time: yesterday,
        deferral: FireDeferral::Begun,
    }] = slots.as_slice()
    else {
        panic!("expected the fire time of yesterday to wait, got {slots:?}")
    };
    assert_eq!(
        yesterday.date_naive() + chrono::Days::new(1),
        now.date_naive()
    );
    assert!(!has_more_due, "a fire time that waits does not spin");
    assert!(refusal_rows(&fx, schedule).await.is_empty());

    fx.ensure_coverage_now().await;
    let (slots, _, has_more_due) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(*yesterday)], "{slots:?}");
    assert!(has_more_due, "the fire time of today is due");
    let (slots, _, _) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(*yesterday + days(1))], "{slots:?}");
}

#[tokio::test]
async fn a_deferred_fire_whose_day_ends_with_no_range_gets_one_and_fires() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "deferred.day", fx.period_14d_class, 1).await;
    let _now = fx.advance_clock(5 * DAY + MINUTE).await;
    let deferred_at = first + days(4);
    let deferral_of = |slots: &[FireSlotOutcome]| match slots {
        [FireSlotOutcome::Deferred {
            fire_time,
            deferral,
        }] if *fire_time == deferred_at => *deferral,
        other => panic!("expected the fire time of today to wait, got {other:?}"),
    };
    let (slots, _, _) = fire(&fx.core, schedule).await;
    assert_eq!(deferral_of(&slots), FireDeferral::Begun);
    let (slots, _, _) = fire(&fx.core, schedule).await;
    assert_eq!(deferral_of(&slots), FireDeferral::Continued);

    let _now = fx.advance_clock(DAY).await;
    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(deferred_at)], "the deferred time alone");
    assert_eq!((next_fire_at, has_more_due), (deferred_at + days(1), true));

    fx.ensure_coverage_now().await;
    let (slots, _, _) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(deferred_at + days(1))], "{slots:?}");
}

/// A change of the stored state of the id range of today.
#[derive(Clone, Copy, Debug)]
enum RangeChange {
    Close,
    OpenAgain,
}

async fn change_the_range_of_today(fx: &TaskSendFixture, change: RangeChange) {
    let statement = match change {
        RangeChange::Close => {
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = perennial.perennial_now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2 AND state = 1"
        }
        RangeChange::OpenAgain => {
            "UPDATE perennial.perennial_partition_ranges SET state = 1, closed_at = NULL \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2 AND state = 2"
        }
    };
    let changed = sql::query(statement)
        .bind(fx.period_14d_class)
        .bind(fx.mint_id_at_db_now().await)
        .execute(&fx.pool)
        .await
        .expect("change the range of today");
    assert_eq!(changed.rows_affected(), 1, "{change:?}");
}

/// A close pass under a database clock that was ahead for a time closes the
/// range of a day that is not over. A fire time of that day is not lost.
#[tokio::test]
async fn a_fire_time_of_today_waits_while_its_range_is_closed_and_fires_when_it_opens_again() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "clock.step", fx.period_14d_class, 1).await;
    let _now = fx.advance_clock(DAY + MINUTE).await;
    change_the_range_of_today(&fx, RangeChange::Close).await;

    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;
    let waits = FireSlotOutcome::Deferred {
        fire_time: first,
        deferral: FireDeferral::Begun,
    };
    assert_eq!(slots, vec![waits]);
    assert_eq!((next_fire_at, has_more_due), (first, false));
    assert!(refusal_rows(&fx, schedule).await.is_empty());

    change_the_range_of_today(&fx, RangeChange::OpenAgain).await;
    let (slots, _, _) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(first)], "{slots:?}");
}

/// The two kinds of a schedule's target.
#[derive(Clone, Copy, Debug)]
enum Target {
    Task,
    Workflow,
}

const WORKFLOW: &str = "dur.range";

impl Target {
    const BOTH: [Self; 2] = [Self::Task, Self::Workflow];

    fn schedule_target(self) -> ScheduleTarget {
        match self {
            Self::Task => ScheduleTarget::Task {
                task_name: "t.echo".to_owned(),
                priority: None,
                deadline_after: None,
            },
            Self::Workflow => ScheduleTarget::Workflow {
                workflow_name: WORKFLOW.to_owned(),
                version: 1,
            },
        }
    }

    fn retention_class_id(self, h: &GraphTestHarness) -> i16 {
        match self {
            Self::Task => h.task_class_id,
            Self::Workflow => h.workflow_class_id,
        }
    }
}

/// The id range that holds a fire time of a day that is over.
#[derive(Clone, Copy, Debug)]
enum RangeOfTheDay {
    Closed,
    NeverMade,
}

async fn harness() -> GraphTestHarness {
    GraphTestHarness::new(HarnessConfig::default().with_workflow(WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    }))
    .await
}

/// Makes a closed range of the day of `at` in each class when `range` asks for
/// one.
async fn give_the_day_its_range(h: &GraphTestHarness, range: RangeOfTheDay, at: DateTime<Utc>) {
    match range {
        RangeOfTheDay::NeverMade => {}
        RangeOfTheDay::Closed => {
            let that_day = CoverageOptions {
                explicit_dates: Some((at.date_naive(), at.date_naive())),
                ..CoverageOptions::default()
            };
            let made = ensure_partition_coverage(&h.pool, StatementLog::Off, &that_day)
                .await
                .expect("make the range of the day");
            assert!(made.failures.is_empty(), "{:?}", made.failures);
            let closed =
                close_eligible_ranges(&h.pool, StatementLog::Off, &CloseOptions::default())
                    .await
                    .expect("close the range of the day");
            assert!(closed.failures.is_empty(), "{:?}", closed.failures);
        }
    }
}

/// A schedule `name` of `target` every 30 days whose one due fire time was
/// `days_ago` days ago: its id and that fire time.
async fn due_days_ago(
    h: &GraphTestHarness,
    name: &str,
    target: Target,
    days_ago: i64,
) -> (i32, DateTime<Utc>) {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "a schedule with an old fire time".to_owned(),
        pattern: every(30 * DAY),
        timezone: "UTC".to_owned(),
        target: target.schedule_target(),
        plain_input: br#"{"n":1}"#.to_vec(),
        retention_class_id: target.retention_class_id(h),
        catch_up: 1,
    };
    let created = create_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("create");
    let CreateDataScheduleOutcome::Applied {
        schedule_name_id,
        next_fire_at,
        ..
    } = created
    else {
        panic!("expected a new schedule, got {created:?}");
    };
    let due_at = next_fire_at - days(30 + days_ago);
    let moved = crate::test_support::connect(h.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_schedule_state SET next_fire_at = $2 WHERE schedule_name_id = $1",
            &[&schedule_name_id, &due_at],
        )
        .await
        .expect("make the fire time due");
    assert_eq!(moved, 1);
    (schedule_name_id, due_at)
}

/// The answer of a fire by hand of `fire_time`.
async fn fire_by_hand(
    h: &GraphTestHarness,
    name: &str,
    fire_time: DateTime<Utc>,
) -> Result<FireScheduleNowOutcome, ScheduleError> {
    let request = FireScheduleNowRequest {
        name: name.to_owned(),
        fire_time: ScheduleFireTime::new(fire_time).expect("a fire time in whole microseconds"),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "fire by hand".to_owned(),
    };
    fire_schedule_now(&h.pool, StatementLog::Off, None, &request).await
}

/// A task fire and a workflow fire, each by the scheduler and by hand, at a
/// fire time of a day that is over: the day has a closed range, or it never
/// got one.
#[tokio::test]
async fn a_fire_time_of_a_day_that_is_over_fires_for_both_targets_by_both_fires() {
    let h = harness().await;
    // A day of its own for each fire: the run of one keeps its day open.
    let mut day = 2;
    for (index, range) in [RangeOfTheDay::NeverMade, RangeOfTheDay::Closed]
        .into_iter()
        .enumerate()
    {
        for target in Target::BOTH {
            day += 1;
            let name = format!("over.{index}.{target:?}");
            let (schedule, fire_time) = due_days_ago(&h, &name, target, day).await;
            give_the_day_its_range(&h, range, fire_time).await;
            let (slots, next_fire_at, has_more_due) = fire(&h.pool, schedule).await;
            let times: Vec<_> = slots.iter().map(fired_at).collect();
            assert_eq!(times, vec![Some(fire_time)], "{name}: {slots:?}");
            assert_eq!(
                (next_fire_at, has_more_due),
                (fire_time + days(30), false),
                "{name}"
            );
            day += 1;
            let name = format!("over.{index}.{target:?}.by.hand");
            let (_schedule, fire_time) = due_days_ago(&h, &name, target, day).await;
            give_the_day_its_range(&h, range, fire_time).await;
            let by_hand = fire_by_hand(&h, &name, fire_time).await;
            assert!(
                matches!(by_hand, Ok(FireScheduleNowOutcome::Fired { fire_time: at, .. }) if at == fire_time),
                "{name}: by hand: {by_hand:?}"
            );
        }
    }
    h.teardown().await;
}

/// The range of a fire time that is far ahead opens later: the refusal by hand
/// says so, and it is another refusal than that of a day that is over.
#[tokio::test]
async fn a_fire_by_hand_of_a_fire_time_whose_range_opens_later_says_that_it_is_not_open_yet() {
    let h = harness().await;
    for target in Target::BOTH {
        let name = format!("ahead.{target:?}");
        let (_schedule, ten_days_ago) = due_days_ago(&h, &name, target, 10).await;
        let twenty_days_ahead = ten_days_ago + days(30);
        let by_hand = fire_by_hand(&h, &name, twenty_days_ahead).await;
        assert!(
            matches!(by_hand, Err(ScheduleError::IdRangeNotOpen { fire_time, .. }) if fire_time == twenty_days_ahead),
            "{name}: {by_hand:?}"
        );
    }
    h.teardown().await;
}

async fn hourly_schedule(fx: &TaskSendFixture, name: &str, catch_up: i32) -> i32 {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "br04 fire list cutoff test".to_owned(),
        pattern: every(HOUR),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up,
    };
    match create_data_schedule(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("create hourly schedule")
    {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
        | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
            panic!("expected new schedule, got {other:?}")
        }
    }
}

/// Exact-count test: `list_fires` stops querying older period leaves
/// once the newest leaves have already supplied `size + 1` rows.
#[tokio::test]
async fn list_fires_stops_reading_older_leaves_once_page_limit_is_filled() {
    use crate::test_support::LogCapture;

    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let schedule_id = hourly_schedule(&fx, "br04.cutoff.leaves", 4).await;

    let _ = fx.advance_clock(HOUR + MINUTE).await;
    let (day0_slots, _, _) = fire(&fx.core, schedule_id).await;
    assert_eq!(day0_slots.len(), 1);

    for _ in 0..5 {
        let _ = fx.advance_clock(DAY).await;
        fx.ensure_coverage_now().await;
    }
    let _ = fx.advance_clock(3 * HOUR + MINUTE).await;
    let (newest_slots, _, _) = fire(&fx.core, schedule_id).await;
    assert!(newest_slots.len() >= 3, "{newest_slots:?}");

    let open_period_leaves: i64 = sql::query_scalar(
        "SELECT count(*) \
         FROM perennial.perennial_partition_ranges p \
         JOIN perennial.perennial_retention_classes rc ON rc.retention_class_id = p.retention_class_id \
         WHERE rc.family = 1 AND rc.kind = 1 AND p.state IN (1, 2, 5)",
    )
    .fetch_one(&fx.pool)
    .await
    .expect("count open task period leaves");
    assert!(open_period_leaves >= 8, "got {open_period_leaves}");

    let capture = LogCapture::new();
    let page = {
        let _installed = capture.set_default();
        list_fires(
            &fx.core,
            StatementLog::Info,
            &ScheduleFiresPageRequest::first("br04.cutoff.leaves", 2).expect("page size"),
        )
        .await
        .expect("list fires")
    };
    assert_eq!(page.entries.len(), 2);
    assert!(page.has_more);

    let task_leaf_queries = capture
        .events()
        .iter()
        .filter(|event| event.target == "perennial.sql")
        .filter(|event| event.field("statement") == Some("schedules_list_fires_task_leaf"))
        .count();
    let max_expected = usize::try_from(open_period_leaves).expect("fits usize") - 4;
    assert!(
        task_leaf_queries <= max_expected,
        "queried {task_leaf_queries} task leaves out of {open_period_leaves} open period \
         leaves; expected early cutoff to skip at least 4 older daily leaves"
    );
}
