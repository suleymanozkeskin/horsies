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
use crate::broker::registries::{CodeScheduleDeclaration, RetentionKind, ScheduleTargetSpec};
use crate::core::{IntervalSchedule, SchedulePattern};
use crate::test_support::TestDatabase;

const SCHEDULE_NAME: &str = "every.minute";
const SCHEDULE_INPUT: &[u8] = b"\"scheduled\"";
const ONE_MINUTE: Duration = Duration::from_secs(60);

fn every_minute_schedule() -> CodeScheduleDeclaration {
    CodeScheduleDeclaration {
        name: SCHEDULE_NAME.to_owned(),
        target: ScheduleTargetSpec::Task {
            task_name: ECHO.to_owned(),
            priority: None,
            deadline_after: None,
            retention: RetentionKind::Period { days: 14 },
        },
        pattern: SchedulePattern::Interval(IntervalSchedule { every: ONE_MINUTE }),
        time_zone: "UTC".to_owned(),
        catch_up: 1,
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
