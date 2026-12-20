//! The schedule fire of a step of a test runtime, on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use uuid::Uuid;

use super::tests::{definitions, end_outcome, idle, runtime_with, ECHO};
use super::*;
use crate::check::{
    DeclaredCodeSchedule, DeclaredNumber, DeclaredQueue, DeclaredQueueCap, DeclaredRetention,
    DeclaredScheduleTarget, DeclaredTargetRetention,
};
use crate::core::{IntervalSchedule, SchedulePattern};
use crate::test_support::TestDatabase;

const SCHEDULE_NAME: &str = "every.minute";
const SCHEDULE_INPUT: &[u8] = b"\"scheduled\"";
const ONE_MINUTE: Duration = Duration::from_secs(60);

fn every_minute_schedule() -> DeclaredCodeSchedule {
    DeclaredCodeSchedule {
        name: SCHEDULE_NAME.to_owned(),
        target: DeclaredScheduleTarget::Task {
            task_name: ECHO.to_owned(),
            priority: None,
            deadline_after_micros: None,
            retention: DeclaredTargetRetention::Resolved(DeclaredRetention::Days(14.into())),
        },
        pattern_text: r#"{"kind":"interval","every":"PT1M"}"#.to_owned(),
        time_zone: "UTC".to_owned(),
        catch_up: 1.into(),
        input: SCHEDULE_INPUT.to_vec(),
    }
}

async fn task_run_ids(database: &TestDatabase) -> Vec<Uuid> {
    database
        .client()
        .query("SELECT id FROM horsies.horsies_task_runs ORDER BY id", &[])
        .await
        .expect("read the task runs")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A schedule that is not due on the test clock fires nothing; once the
/// clock passes its next fire time, the next step fires it and the same
/// steps run the fired task to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schedule_that_is_due_on_the_test_clock_fires_at_the_next_step_and_its_task_run_ends() {
    let database = TestDatabase::create_empty().await;
    let mut inputs = definitions();
    inputs.definitions.code_schedules = vec![every_minute_schedule()];
    let runtime = runtime_with(inputs, &database).await;

    idle(&runtime).await;
    assert!(
        task_run_ids(&database).await.is_empty(),
        "no slot is due before the clock moves"
    );

    runtime
        .clock()
        .advance(ONE_MINUTE * 2)
        .await
        .expect("the clock advances");
    idle(&runtime).await;
    let runs = task_run_ids(&database).await;
    assert_eq!(runs.len(), 1, "one slot fires (catch up 1): {runs:?}");
    assert!(
        end_outcome(&database, runs[0]).await.is_some(),
        "the task run of the fire ended"
    );
    runtime.close().await.expect("close");
}

/// The refusal that `create` answers for `inputs`: the codes of its check
/// problems. The runtime is never built.
async fn refused_codes(
    inputs: TestRuntimeInputs,
    database: &TestDatabase,
) -> Vec<crate::check::CheckProblemCode> {
    use crate::testing::refusal::CreateRefusal;

    let Err(error) = TestRuntime::create(inputs, database.url()).await else {
        panic!("the definitions are refused");
    };
    let CreateRefusal::InvalidConfig(invalid) = error.into_refusal() else {
        panic!("the check refuses the definitions as InvalidConfig");
    };
    invalid
        .problems
        .problems()
        .iter()
        .map(|problem| problem.code)
        .collect()
}

/// A schedule time zone that is no IANA name is refused by `create` as
/// `TIME_ZONE_UNKNOWN`; the core never panics at registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schedule_time_zone_that_is_no_iana_name_is_refused_by_create() {
    use crate::check::CheckProblemCode;

    let database = TestDatabase::create_empty().await;
    for time_zone in ["Nope/Zone", "+05:00", "europe/berlin", ""] {
        let mut inputs = definitions();
        let mut schedule = every_minute_schedule();
        schedule.time_zone = time_zone.to_owned();
        inputs.definitions.code_schedules = vec![schedule];
        let codes = refused_codes(inputs, &database).await;
        assert!(
            codes.contains(&CheckProblemCode::TimeZoneUnknown),
            "time zone {time_zone:?}: {codes:?}"
        );
    }
}

/// A queue priority outside 1 to 100 is refused by `create` as
/// `VALUE_OUT_OF_BOUND`, also a priority that no 16-bit or 64-bit integer
/// holds and a number with a fraction; the core never panics at
/// registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_priority_outside_1_to_100_is_refused_by_create() {
    use crate::check::CheckProblemCode;

    let database = TestDatabase::create_empty().await;
    let priorities = [
        DeclaredNumber::Whole(-1),
        DeclaredNumber::Whole(0),
        DeclaredNumber::Whole(101),
        DeclaredNumber::Whole(i64::from(i16::MAX) + 1),
        DeclaredNumber::Whole(i64::MAX),
        DeclaredNumber::WholeOutside64Bits {
            sign: crate::check::DeclaredSign::Positive,
            text: "18446744073709551616".to_owned(),
        },
        DeclaredNumber::NotWhole {
            text: "1.5".to_owned(),
        },
    ];
    for priority in priorities {
        let mut inputs = definitions();
        inputs.definitions.queues = vec![DeclaredQueue {
            name: "default".to_owned(),
            priority: priority.clone(),
            cap: DeclaredQueueCap::Unlimited,
        }];
        let codes = refused_codes(inputs, &database).await;
        assert_eq!(
            codes,
            vec![CheckProblemCode::ValueOutOfBound],
            "priority {priority}: one problem for one cause"
        );
    }
}

/// A queue that names no priority of its own (the one default queue) has the
/// default queue priority, which the check accepts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_default_queue_has_the_default_queue_priority() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with(definitions(), &database).await;
    let stored: i16 = database
        .client()
        .query_one(
            "SELECT priority FROM horsies.horsies_queues WHERE name = 'default'",
            &[],
        )
        .await
        .expect("read the default queue")
        .get(0);
    assert_eq!(
        stored, 50,
        "the API model fixes the default queue priority at 50"
    );
    runtime.close().await.expect("close");
}
