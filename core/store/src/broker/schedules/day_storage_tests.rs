//! Live PostgreSQL tests of a fire time whose day is over, has no id range, and does not
//! get one: its storage step fails, or another worker holds it.
//!
//! Such a fire time is not lost. It is deferred with a cause of its own, writes no
//! refused-fire row, and a later tick fires it. A day that retention purged is refused all
//! the same.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use super::id_range_tests::{at_noon, daily, make_the_range_of_today, purge_began, refusal_rows};
use super::*;
use crate::broker::partition_maintenance::close_eligible_ranges;
use crate::history::commands::CloseOptions;
use crate::history::ddl::runtime_names::period_leaf_name;
use crate::test_support::schedules_id_range::{days, fire, fired_at, DAY};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::defaults::LOCK_NS_PARTITION_DDL;

const MINUTE: Duration = Duration::from_secs(60);

/// From now on each DDL statement of this database ends its own connection: the storage step
/// of a day loses its connection, and no other statement of a fire does.
async fn cut_the_connection_of_each_ddl_statement(fx: &TaskSendFixture) {
    for statement in [
        "CREATE FUNCTION public.cut_the_connection() RETURNS event_trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             PERFORM pg_catalog.pg_terminate_backend(pg_catalog.pg_backend_pid()); \
             PERFORM pg_catalog.pg_sleep(1); \
         END $$",
        "CREATE EVENT TRIGGER cut_the_connection ON ddl_command_start \
         EXECUTE FUNCTION public.cut_the_connection()",
    ] {
        let _made = sql::query(statement)
            .execute(&fx.pool)
            .await
            .expect("make the fault");
    }
}

async fn repair_the_ddl_statements(fx: &TaskSendFixture) {
    let _dropped = sql::query("DROP EVENT TRIGGER cut_the_connection")
        .execute(&fx.pool)
        .await
        .expect("end the fault");
}

/// A daily schedule after a stop of five days: only today has its id range, so the day of the
/// first fire time of the result has none. Gives the schedule and that fire time.
async fn after_five_stopped_days(fx: &TaskSendFixture, name: &str) -> (i32, DateTime<Utc>) {
    at_noon(fx).await;
    let (schedule, first) = daily(fx, name, fx.period_14d_class, 2).await;
    let _now = fx.advance_clock(5 * DAY + MINUTE).await;
    make_the_range_of_today(fx).await;
    (schedule, first + days(3))
}

fn deferred(
    fire_time: DateTime<Utc>,
    cause: FireDeferralCause,
    deferral: FireDeferral,
) -> Vec<FireSlotOutcome> {
    vec![FireSlotOutcome::Deferred {
        fire_time,
        cause,
        deferral,
    }]
}

fn by_hand(name: &str, fire_time: DateTime<Utc>, command_id: Uuid) -> FireScheduleNowRequest {
    FireScheduleNowRequest {
        name: name.to_owned(),
        fire_time: ScheduleFireTime::new(fire_time).expect("whole microseconds"),
        command_id,
        operator_reason: "a missed day".to_owned(),
    }
}

#[tokio::test]
async fn a_lost_connection_in_the_storage_step_defers_the_fire_and_a_later_tick_fires_it() {
    let fx = TaskSendFixture::new().await;
    let (schedule, missed) = after_five_stopped_days(&fx, "lost.connection").await;
    let not_made = FireDeferralCause::DayStorageNotMade;
    cut_the_connection_of_each_ddl_statement(&fx).await;

    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;
    assert_eq!(slots, deferred(missed, not_made, FireDeferral::Begun));
    assert_eq!((next_fire_at, has_more_due), (missed, false));

    // More fire times pass than `catch_up` takes: the deferred one is still the first.
    let _now = fx.advance_clock(2 * DAY).await;
    let (slots, next_fire_at, _) = fire(&fx.core, schedule).await;
    assert_eq!(slots, deferred(missed, not_made, FireDeferral::Continued));
    assert_eq!(next_fire_at, missed);
    assert!(refusal_rows(&fx, schedule).await.is_empty());

    repair_the_ddl_statements(&fx).await;
    let (slots, next_fire_at, has_more_due) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(missed)], "{slots:?}");
    assert_eq!((next_fire_at, has_more_due), (missed + days(1), true));
    assert!(refusal_rows(&fx, schedule).await.is_empty());
}

#[tokio::test]
async fn a_day_that_another_worker_makes_defers_the_fire_until_it_is_made() {
    let fx = TaskSendFixture::new().await;
    let (schedule, missed) = after_five_stopped_days(&fx, "another.worker").await;
    let leaf = period_leaf_name(
        "perennial_task_runs",
        fx.period_14d_class,
        missed.date_naive(),
    )
    .expect("a leaf name");
    let holder = crate::test_support::connect(fx.pool.url()).await;
    let answer_of = async |statement: &str| -> bool {
        holder
            .query_one(statement, &[&LOCK_NS_PARTITION_DDL, &leaf.as_str()])
            .await
            .expect("the DDL lock of the day")
            .get(0)
    };
    assert!(answer_of("SELECT pg_try_advisory_lock($1::integer, hashtext($2::text))").await);

    let (slots, next_fire_at, _) = fire(&fx.core, schedule).await;
    let held = FireDeferralCause::DayStorageMadeByAnotherWorker;
    assert_eq!(slots, deferred(missed, held, FireDeferral::Begun));
    assert_eq!(next_fire_at, missed);
    let by_hand = fire_schedule_now(
        &fx.core,
        StatementLog::Off,
        None,
        &by_hand("another.worker", missed, fx.mint_id_at_db_now().await),
    )
    .await;
    assert!(
        matches!(&by_hand, Err(ScheduleError::IdRangeNotOpen { fire_time, .. }) if *fire_time == missed),
        "{by_hand:?}"
    );

    assert!(answer_of("SELECT pg_advisory_unlock($1::integer, hashtext($2::text))").await);
    let (slots, _, _) = fire(&fx.core, schedule).await;
    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(missed)], "{slots:?}");
    assert!(refusal_rows(&fx, schedule).await.is_empty());
}

/// Retention purged one day, and a newer one has no range. The storage step fails: the fire of
/// the purged day is refused for good, and only the other one waits.
#[tokio::test]
async fn a_purged_day_is_refused_also_when_the_storage_step_of_another_day_fails() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "purged.and.missing", fx.period_14d_class, 5).await;
    let _now = fx.advance_clock(5 * DAY + MINUTE).await;
    make_the_range_of_today(&fx).await;
    let closed = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close the days that are over");
    assert!(closed.failures.is_empty(), "{:?}", closed.failures);
    purge_began(&fx, first).await;
    cut_the_connection_of_each_ddl_statement(&fx).await;

    let (slots, next_fire_at, _) = fire(&fx.core, schedule).await;

    assert!(
        matches!(slots.first(), Some(FireSlotOutcome::Refused { fire_time, cause: ScheduleRefusalCause::IdRangeClosed, .. }) if *fire_time == first),
        "{slots:?}"
    );
    let waits = deferred(
        next_fire_at,
        FireDeferralCause::DayStorageNotMade,
        FireDeferral::Begun,
    );
    assert_eq!(slots.last(), waits.first(), "{slots:?}");
    assert!(next_fire_at > first);
    let refused = refusal_rows(&fx, schedule).await;
    assert_eq!(refused, vec![(first, 1, 0)]);
}

#[tokio::test]
async fn a_fire_by_hand_gets_the_failure_of_the_storage_step_and_the_same_command_fires_later() {
    let fx = TaskSendFixture::new().await;
    let (_schedule, missed) = after_five_stopped_days(&fx, "by.hand").await;
    let request = by_hand("by.hand", missed, fx.mint_id_at_db_now().await);
    cut_the_connection_of_each_ddl_statement(&fx).await;

    let failed = fire_schedule_now(&fx.core, StatementLog::Off, None, &request).await;
    assert!(
        matches!(&failed, Err(ScheduleError::Broker(error)) if error.is_retryable()),
        "{failed:?}"
    );

    repair_the_ddl_statements(&fx).await;
    let fired = fire_schedule_now(&fx.core, StatementLog::Off, None, &request).await;
    assert!(
        matches!(&fired, Ok(FireScheduleNowOutcome::Fired { fire_time, .. }) if *fire_time == missed),
        "{fired:?}"
    );
}

/// The answer of the fire transaction that opens the ranges of `runs`: its slots, the next
/// fire time, and whether more fire times are due.
async fn second_transaction(
    fx: &TaskSendFixture,
    batch: FireBatch<'_>,
    runs: &[RunOfCall],
) -> (Vec<FireSlotOutcome>, DateTime<Utc>, bool) {
    let storage = over_days::make_ranges(&fx.core, StatementLog::Off, runs).await;
    let days = OverDays::Open {
        runs,
        storage: &storage,
    };
    match fire_batch(&fx.core, StatementLog::Off, None, batch, days).await {
        Ok(FireBatchEnd::Ended(FireScheduleSlotOutcome::Processed {
            slots,
            next_fire_at,
            has_more_due,
            ..
        })) => (slots, next_fire_at, has_more_due),
        Ok(FireBatchEnd::Ended(other)) => panic!("expected a processed fire, got {other:?}"),
        Ok(FireBatchEnd::MetOverDays(runs)) => panic!("the days were named again: {runs:?}"),
        Err(error) => panic!("the fire failed: {error}"),
    }
}

/// The runs that the first fire transaction names, because their day is over.
async fn first_transaction(fx: &TaskSendFixture, batch: FireBatch<'_>) -> Vec<RunOfCall> {
    match fire_batch(&fx.core, StatementLog::Off, None, batch, OverDays::Name).await {
        Ok(FireBatchEnd::MetOverDays(runs)) => runs,
        Ok(FireBatchEnd::Ended(outcome)) => panic!("no day was named: {outcome:?}"),
        Err(error) => panic!("the fire failed: {error}"),
    }
}

fn batch_of(schedule_name_id: i32, batch_cap: usize) -> FireBatch<'static> {
    FireBatch {
        schedule_name_id,
        batch_cap,
        codec: None,
    }
}

/// The next tick fires `left` and refuses nothing.
async fn assert_the_next_tick_fires(fx: &TaskSendFixture, schedule: i32, left: DateTime<Utc>) {
    assert!(refusal_rows(fx, schedule).await.is_empty());
    let (slots, _, _) = fire(&fx.core, schedule).await;
    assert_eq!(slots.first().and_then(fired_at), Some(left), "{slots:?}");
    assert!(refusal_rows(fx, schedule).await.is_empty());
}

/// The first transaction ran out of time after the first of two days that are over.
#[tokio::test]
async fn a_day_that_the_first_transaction_had_no_time_for_is_left_and_not_refused() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "cut.by.time", fx.period_14d_class, 2).await;
    let _now = fx.advance_clock(6 * DAY - MINUTE).await;
    make_the_range_of_today(&fx).await;
    let (missed, left) = (first + days(3), first + days(4));
    let batch = batch_of(schedule, 32);
    let runs = first_transaction(&fx, batch).await;
    assert_eq!(runs.len(), 2, "{runs:?}");

    let (slots, next_fire_at, has_more_due) = second_transaction(&fx, batch, &runs[..1]).await;

    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(missed)], "{slots:?}");
    assert_eq!((next_fire_at, has_more_due), (left, true));
    assert_the_next_tick_fires(&fx, schedule, left).await;
}

/// The day of the newest fire time has no range, and it ends between the two transactions.
#[tokio::test]
async fn a_day_that_ends_between_the_two_transactions_is_left_and_not_refused() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "midnight", fx.period_14d_class, 2).await;
    let _now = fx.advance_clock(5 * DAY + MINUTE).await;
    let (missed, left) = (first + days(3), first + days(4));
    let batch = batch_of(schedule, 32);
    let runs = first_transaction(&fx, batch).await;
    assert_eq!(runs.len(), 1, "the day of today is not over: {runs:?}");
    let _after_midnight = fx.advance_clock(DAY / 2).await;

    let (slots, next_fire_at, has_more_due) = second_transaction(&fx, batch, &runs).await;

    let times: Vec<_> = slots.iter().map(fired_at).collect();
    assert_eq!(times, vec![Some(missed)], "{slots:?}");
    assert_eq!((next_fire_at, has_more_due), (left, true));
    assert_the_next_tick_fires(&fx, schedule, left).await;
}

/// Another scheduler fires the named fire time between the two transactions, so the second
/// one meets the next day first.
#[tokio::test]
async fn a_day_that_another_scheduler_moved_on_to_is_left_and_not_refused() {
    let fx = TaskSendFixture::new().await;
    at_noon(&fx).await;
    let (schedule, first) = daily(&fx, "two.schedulers", fx.period_14d_class, 2).await;
    let _now = fx.advance_clock(6 * DAY - MINUTE).await;
    make_the_range_of_today(&fx).await;
    let (missed, left) = (first + days(3), first + days(4));
    let batch = batch_of(schedule, 1);
    let runs = first_transaction(&fx, batch).await;
    let other = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 1)
        .await
        .expect("the fire of the other scheduler");
    assert!(
        matches!(&other, FireScheduleSlotOutcome::Processed { slots, .. } if slots.first().and_then(fired_at) == Some(missed)),
        "{other:?}"
    );

    let answer = second_transaction(&fx, batch, &runs).await;

    assert_eq!(answer, (Vec::new(), left, true));
    assert_the_next_tick_fires(&fx, schedule, left).await;
}
