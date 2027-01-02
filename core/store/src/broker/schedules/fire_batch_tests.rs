//! Tests of the time of one fire transaction. A transaction that passes its
//! deadline commits nothing, so a backlog that needs more time than one
//! transaction has is fired over several transactions, and each of them
//! commits the fire times that it decided.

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
use crate::broker::pools::session_core_pool_for_test_url_with_timeout;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::core::config::IntervalSchedule;

/// The time of one fire transaction in the test: the pool timeout.
const TRANSACTION_SECONDS: u32 = 4;

/// The missed fire times. The write of each run takes at least 0.3 seconds
/// ([`SLOW_RUN_WRITES`]), so all of them together need 6 seconds.
const MISSED: i32 = 20;

/// Each statement that writes attempt entries takes 0.3 seconds more: a
/// database that answers slowly.
const SLOW_RUN_WRITES: &str = "\
CREATE FUNCTION perennial.test_slow_run_write() RETURNS trigger LANGUAGE plpgsql AS $$ \
BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $$; \
CREATE TRIGGER test_slow_run_write AFTER INSERT ON perennial.perennial_attempt_queue \
FOR EACH STATEMENT EXECUTE FUNCTION perennial.test_slow_run_write();";

#[tokio::test(start_paused = true)]
async fn a_fire_transaction_takes_one_more_fire_time_while_half_of_its_time_is_left() {
    let deadline = WorkDeadline::caller_work(Duration::from_secs(30));
    assert!(has_time_for_one_more(deadline), "at the start");
    tokio::time::advance(Duration::from_secs(15)).await;
    assert!(has_time_for_one_more(deadline), "with one half left");
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(!has_time_for_one_more(deadline), "with less than one half");
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(!has_time_for_one_more(deadline), "after the deadline");
}

/// A schedule each minute that catches up [`MISSED`] fire times: its id and
/// its first fire time.
async fn each_minute(fx: &TaskSendFixture) -> (i32, DateTime<Utc>) {
    let request = CreateDataScheduleRequest {
        name: "slow.backlog".to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a schedule with a backlog".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.forever_class,
        catch_up: MISSED,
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

#[tokio::test]
async fn a_backlog_that_needs_more_time_than_one_transaction_has_fires_over_several_transactions() {
    let fx = TaskSendFixture::new().await;
    let (schedule, first) = each_minute(&fx).await;
    let missed = u32::try_from(MISSED).expect("a count");
    let _now = fx.advance_clock(missed * Duration::from_secs(60)).await;
    let _made = sql::raw_sql(SLOW_RUN_WRITES)
        .execute(&fx.pool)
        .await
        .expect("make the run writes slow");
    let pool = session_core_pool_for_test_url_with_timeout(fx.pool.url(), 1, TRANSACTION_SECONDS);

    let mut fired: Vec<DateTime<Utc>> = Vec::new();
    for transaction in 1..=missed {
        let outcome = fire_schedule_slot(&pool, StatementLog::Off, None, schedule, 32).await;
        let Ok(FireScheduleSlotOutcome::Processed {
            slots,
            has_more_due,
            ..
        }) = &outcome
        else {
            panic!("fire transaction {transaction} of the backlog committed nothing: {outcome:?}")
        };
        for slot in slots {
            let FireSlotOutcome::Fired { fire_time, .. } = slot else {
                panic!("expected a fired run, got {slot:?}")
            };
            fired.push(*fire_time);
        }
        if !has_more_due {
            break;
        }
    }

    let each_missed: Vec<DateTime<Utc>> = (0..MISSED)
        .map(|index| first + ChronoDuration::minutes(i64::from(index)))
        .collect();
    assert_eq!(
        fired, each_missed,
        "each missed fire time once, oldest first"
    );
    pool.close();
}
