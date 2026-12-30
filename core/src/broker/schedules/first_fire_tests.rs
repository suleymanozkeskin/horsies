//! Live PostgreSQL tests of the first fire time of a schedule whose
//! transaction waited for a lock. A create waits behind a registration or
//! another create. A change and a registration of declared schedules wait behind
//! a fire, which holds the row of its schedule. A schedule has no fire time
//! from before the end of that wait.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::time::{Duration, Instant};

use super::*;
use crate::broker::registries::code_schedules::declare_code_schedules;
use crate::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::port_tests::support::GraphTestHarness;
use perennial_core_model::core::config::IntervalSchedule;
use perennial_core_model::core::declarations::CodeScheduleDeclaration;

const TASK: &str = "t.echo";

/// The longest time that a test waits for a session to wait for a lock.
const LOCK_WAIT_LIMIT: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(5);

/// What another session holds while a call waits.
#[derive(Debug, Clone, Copy)]
enum Held {
    /// The registry order lock.
    RegistryOrder,
    /// The row of each schedule.
    ScheduleRows,
}

fn every(seconds: u64) -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(seconds),
    })
}

fn target() -> ScheduleTarget {
    ScheduleTarget::Task {
        task_name: TASK.to_owned(),
        priority: None,
        deadline_after: None,
    }
}

/// Returns once a session of the test database waits for a lock.
async fn until_a_session_waits_for_a_lock(h: &GraphTestHarness) {
    let started = Instant::now();
    loop {
        let waiting: i64 =
            h.db.client()
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity \
                     WHERE datname = current_database() AND wait_event_type = 'Lock'",
                    &[],
                )
                .await
                .expect("read the waiting sessions")
                .get(0);
        if waiting > 0 {
            return;
        }
        assert!(
            started.elapsed() < LOCK_WAIT_LIMIT,
            "no session waited for a lock within {LOCK_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Lets ten minutes pass for each open transaction: the clock of the database
/// moves, and the start of the transaction does not. Gives the time after them.
async fn let_ten_minutes_pass(h: &GraphTestHarness) -> DateTime<Utc> {
    let client = h.db.client();
    client
        .batch_execute(
            "CREATE OR REPLACE FUNCTION perennial.perennial_clock_timestamp() RETURNS timestamptz \
             LANGUAGE sql VOLATILE PARALLEL SAFE \
             AS 'SELECT clock_timestamp() + interval ''10 minutes'''",
        )
        .await
        .expect("move the clock of the database");
    client
        .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
        .await
        .expect("read the clock of the database")
        .get(0)
}

/// Runs `call`, which waits for ten minutes until another session lets go of
/// `held`. Gives the answer of the call and the time at the end of the wait.
async fn after_a_long_wait<T>(
    h: &GraphTestHarness,
    held: Held,
    call: impl Future<Output = T>,
) -> (T, DateTime<Utc>) {
    let hold = match held {
        Held::RegistryOrder => {
            format!("BEGIN; SELECT pg_advisory_xact_lock({LOCK_NS_REGISTRY_ORDER}, 0)")
        }
        Held::ScheduleRows => {
            "BEGIN; SELECT schedule_name_id FROM perennial.perennial_schedule_state FOR UPDATE"
                .to_owned()
        }
    };
    let holder = h.db.connect().await;
    holder.batch_execute(&hold).await.expect("take the lock");
    let end_of_the_wait = async {
        until_a_session_waits_for_a_lock(h).await;
        let ended_at = let_ten_minutes_pass(h).await;
        holder.batch_execute("COMMIT").await.expect("let go");
        ended_at
    };
    tokio::join!(call, end_of_the_wait)
}

/// Creates the schedule `name`, which fires each second; gives its first fire
/// time.
async fn create(h: &GraphTestHarness, name: &str) -> DateTime<Utc> {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a schedule of each second".to_owned(),
        pattern: every(1),
        timezone: "UTC".to_owned(),
        target: target(),
        plain_input: b"{}".to_vec(),
        retention_class_id: h.task_class_id,
        catch_up: 1,
    };
    match create_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("create the schedule")
    {
        CreateDataScheduleOutcome::Applied { next_fire_at, .. } => next_fire_at,
        other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
        | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
            panic!("a new schedule, not {other:?}")
        }
    }
}

/// Changes the schedule `name` to fire every two seconds; gives its next fire
/// time.
async fn change(h: &GraphTestHarness, name: &str) -> DateTime<Utc> {
    let request = UpdateDataScheduleRequest {
        name: name.to_owned(),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a schedule of every two seconds".to_owned(),
        pattern: every(2),
        timezone: "UTC".to_owned(),
        target: target(),
        plain_input: b"{}".to_vec(),
        retention_class_id: h.task_class_id,
        catch_up: 1,
    };
    match update_data_schedule(&h.pool, StatementLog::Off, &request, None)
        .await
        .expect("change the schedule")
    {
        UpdateDataScheduleOutcome::Applied {
            next_fire_at,
            next_fire_recalculated,
            ..
        } => {
            assert!(next_fire_recalculated, "the pattern changed");
            next_fire_at
        }
        other @ UpdateDataScheduleOutcome::AlreadyApplied { .. } => {
            panic!("a new change, not {other:?}")
        }
    }
}

/// Declares the schedules `names`, which fire each second, in the code of the
/// app.
async fn declare(h: &GraphTestHarness, names: &[&str]) {
    let declared = names
        .iter()
        .map(|name| CodeScheduleDeclaration::test_of_task(name, TASK, every(1)))
        .collect();
    let _ids = declare_code_schedules(h.db.url(), h.ids.worker_id, declared)
        .await
        .expect("declare the schedules");
}

async fn next_fire_of(h: &GraphTestHarness, name: &str) -> DateTime<Utc> {
    h.db.client()
        .query_one(
            "SELECT s.next_fire_at FROM perennial.perennial_schedule_state AS s \
             JOIN perennial.perennial_schedule_names AS n USING (schedule_name_id) WHERE n.name = $1",
            &[&name],
        )
        .await
        .expect("read the next fire time")
        .get(0)
}

#[tokio::test]
async fn a_created_schedule_has_no_fire_time_from_before_the_end_of_its_lock_wait() {
    let h = GraphTestHarness::default_harness().await;

    let (first_fire, waited_until) =
        after_a_long_wait(&h, Held::RegistryOrder, create(&h, "created")).await;

    assert!(
        first_fire > waited_until,
        "the first fire is at {first_fire}, and the wait ended at {waited_until}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_changed_schedule_has_no_fire_time_from_before_the_end_of_its_lock_wait() {
    let h = GraphTestHarness::default_harness().await;
    let _first_fire = create(&h, "changed").await;

    let (next_fire, waited_until) =
        after_a_long_wait(&h, Held::ScheduleRows, change(&h, "changed")).await;

    assert!(
        next_fire > waited_until,
        "the next fire is at {next_fire}, and the wait ended at {waited_until}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_declared_schedule_has_no_fire_time_from_before_the_end_of_its_lock_wait() {
    let h = GraphTestHarness::default_harness().await;
    declare(&h, &["that_fires_now"]).await;

    let both = declare(&h, &["that_fires_now", "declared"]);
    let ((), waited_until) = after_a_long_wait(&h, Held::ScheduleRows, both).await;

    let first_fire = next_fire_of(&h, "declared").await;
    assert!(
        first_fire > waited_until,
        "the first fire is at {first_fire}, and the wait ended at {waited_until}"
    );
    h.teardown().await;
}
