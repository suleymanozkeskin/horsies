//! The tests of `broker::schedules::removed_code_schedule_tests` that use the layer worker.

use crate::worker::scheduler::state::read_due_schedules;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::CodeScheduleDeclaration;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::registries::code_schedules::declare_code_schedules;
use perennial_core_store::broker::schedules::removed_code_schedule_tests::remove_definition;
use perennial_core_store::broker::schedules::{
    fire_schedule_slot, get_schedule, FireScheduleSlotOutcome, ScheduleRecord,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use std::time::Duration;

/// The schedule that a registration removes.
const NAME: &str = "removed";

/// A schedule that stays in the registry.
const KEPT: &str = "kept";

/// The time between two fire times of the schedule.
const EVERY: Duration = Duration::from_secs(60);

fn every_minute() -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule { every: EVERY })
}

/// Registers the code schedules of a build that lists `names`.
async fn register(fx: &TaskSendFixture, names: &[&str]) {
    let listed = names
        .iter()
        .map(|name| CodeScheduleDeclaration::test_of_task(name, "plain_task", every_minute()))
        .collect();
    let _ids = declare_code_schedules(fx.pool.url(), fx.ids.worker_id, listed)
        .await
        .expect("register the code schedules");
}

async fn schedule(fx: &TaskSendFixture) -> ScheduleRecord {
    get_schedule(&fx.core, StatementLog::Off, NAME)
        .await
        .expect("read the schedule")
}

#[tokio::test]
async fn a_removed_code_schedule_is_not_due_and_does_not_fire() {
    let fx = TaskSendFixture::new().await;
    register(&fx, &[NAME, KEPT]).await;
    let removed = schedule(&fx).await.schedule_name_id;
    remove_definition(&fx).await;
    let _now = fx.advance_clock(EVERY * 2).await;

    let fired = fire_schedule_slot(&fx.core, StatementLog::Off, None, removed, 32)
        .await
        .expect("a fire of the removed schedule");
    assert_eq!(fired, FireScheduleSlotOutcome::NotFoundOrRemoved);
    let due: Vec<String> = read_due_schedules(&fx.core, StatementLog::Off, None, 100)
        .await
        .expect("read the due schedules")
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    assert_eq!(
        due,
        vec![KEPT.to_owned()],
        "a tick reads no schedule that cannot fire"
    );
}
