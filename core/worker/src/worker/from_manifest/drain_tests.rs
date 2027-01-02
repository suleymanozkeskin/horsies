//! Tests of a worker built from its manifest whose shared child drains: the
//! slot boots a replacement child while the child drains, new tasks run on
//! the replacement before the drained child ends, the drained child's
//! occupants end by their own rules, a replacement that fails to boot is
//! booted again by the boot rules, and a child that drains while another
//! child of its slot drains gets its replacement at once. Each worker runs in this
//! test process, and its children are real processes of the core test
//! child, on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::loss_tests::{send_attempts_when_open, until_begun};
use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::loss_bodies::{BLOCKING_TASK, NEIGHBOUR_BLOCKING_TASK};
use super::test_child::{
    core_test_child_command, fail_the_next_boot, next_boot_still_fails, recorded_child_pids,
};
use super::tests::{ended_run, registered_class, until};
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children};
use super::wake_up_tests::assert_nothing_left;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{ChildProcessExitKind, RunEndKind, SeatEndCode};
use perennial_core_model::core::declarations::TaskOptionsSpec;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::worker_state::ChildState;
use perennial_core_store::history::reads::detail::TaskRunEndRecord;
use perennial_core_store::test_support::TestDatabase;

/// The stored options of the task that gets stuck: a thread seat cannot
/// stop a body, so a body past its one-second timeout is stuck, and its
/// child drains.
const STUCK_AFTER_ONE_SECOND: &str = r#"{"timeout_micros": 1000000}"#;

/// The stored options of the neighbours and of the new tasks: a timeout far
/// past every bound of the tests, so none of them is stuck.
const NEIGHBOUR_TIMEOUT_OF_TWO_MINUTES: &str = r#"{"timeout_micros": 120000000}"#;

/// The pause of a body that only the kill of its child ends.
const PAUSE_PAST_EVERY_BOUND_MICROS: u64 = 60_000_000;

/// The pause of a new task on the replacement child.
const SHORT_PAUSE_MICROS: u64 = 100_000;

/// The longest wait for a count of the children of a test.
const CHILDREN_WAIT: Duration = Duration::from_secs(30);

/// The seats of the shared thread child: two children that drain at one time
/// hold two runs each.
const SEATS: u32 = 4;

/// A worker of one shared thread child of [`SEATS`] seats that drains for at most
/// `max_drain_time_micros`, with the stuck task and the neighbour task, on a new
/// database.
struct DrainWorker {
    database: TestDatabase,
    pid_directory: TestDir,
    worker: RunningWorker,
    pool: CorePool,
    class: i16,
}

impl DrainWorker {
    async fn start(max_drain_time_micros: u64) -> Self {
        let tasks = [
            (BLOCKING_TASK, ExecutionMode::SharedThread),
            (NEIGHBOUR_BLOCKING_TASK, ExecutionMode::SharedThread),
        ];
        let mut definitions = app_definitions(&tasks, Vec::new());
        for declared in &mut definitions.tasks {
            let options = match declared.name.as_str() {
                BLOCKING_TASK => STUCK_AFTER_ONE_SECOND,
                _ => NEIGHBOUR_TIMEOUT_OF_TWO_MINUTES,
            };
            declared.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
        }
        let children = Children {
            isolated: 0,
            shared_async: 0,
            shared_thread: 1,
        };
        let database = TestDatabase::create_empty().await;
        let pid_directory = TestDir::new();
        let command = core_test_child_command(pid_directory.path());
        let mut document = manifest_document_of(database.url(), &command, &children, &tasks);
        document["profiles"]["one_isolated"]["shared_thread"]["max_drain_time_micros"] =
            json!(max_drain_time_micros);
        document["profiles"]["one_isolated"]["shared_thread"]["seats"] = json!(SEATS);
        document["recovery"]["worker_state_snapshot_interval_micros"] = json!(1_000_000);
        let worker = RunningWorker::start(parsed(&document), definitions);
        let class = registered_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        Self {
            database,
            pid_directory,
            worker,
            pool,
            class,
        }
    }

    /// Sends one task of `task_name` that pauses for `pause_micros`.
    async fn send(&self, task_name: &str, pause_micros: u64) -> Uuid {
        let input = json!({ "micros": pause_micros }).to_string();
        send_attempts_when_open(&self.pool, task_name, self.class, input.as_bytes(), 1).await
    }

    /// Sends a neighbour that pauses for `neighbour_pause_micros` and waits for
    /// its begin, then sends the task that gets stuck: both run on the
    /// serving child, which drains once the stuck task passes its timeout.
    async fn drain_a_child(&self, neighbour_pause_micros: u64) -> (Uuid, Uuid) {
        let neighbour = self
            .send(NEIGHBOUR_BLOCKING_TASK, neighbour_pause_micros)
            .await;
        until_begun(&self.database, neighbour).await;
        let stuck = self
            .send(BLOCKING_TASK, PAUSE_PAST_EVERY_BOUND_MICROS)
            .await;
        until_begun(&self.database, stuck).await;
        (stuck, neighbour)
    }

    /// The count of the children that started.
    fn children(&self) -> usize {
        recorded_child_pids(self.pid_directory.path()).len()
    }

    /// Waits until `count` children started.
    async fn until_children(&self, count: usize) {
        until(
            &format!("{count} children started"),
            CHILDREN_WAIT,
            || async move { self.children() == count },
        )
        .await;
    }

    /// Whether the task run `run` has an end.
    async fn has_ended(&self, run: Uuid) -> bool {
        self.database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
                &[&run],
            )
            .await
            .expect("read the end")
            .get::<_, i64>(0)
            == 1
    }

    /// Stops the worker cleanly, checks that nothing is left, drops the
    /// database, and gives the count of children that ran.
    async fn stop(self) -> usize {
        self.pool.close();
        let stopped = self.worker.stop().await;
        assert_stopped_clean(&stopped);
        let children = assert_nothing_left(self.pid_directory.path(), &self.database).await;
        self.database.drop().await;
        children
    }
}

/// Checks that `record` ended with the seat end `seat_end`, the error code
/// `code` and the signal of the kill of its child.
fn assert_killed_with(record: &TaskRunEndRecord, seat_end: SeatEndCode, code: &str) {
    assert_eq!(record.outcome, RunEndKind::Failed, "{code}");
    assert_eq!(record.ended_how, Some(seat_end), "{code}");
    assert_eq!(record.error_code.as_deref(), Some(code));
    assert_eq!(
        (record.exit_kind, record.exit_value),
        (Some(ChildProcessExitKind::OsSignal), Some(9)),
        "{code}: the signal of the kill"
    );
}

/// The time that `record` held its seat: from its begin to its end.
fn held(record: &TaskRunEndRecord) -> Duration {
    let began = record.began_at.expect("the attempt began");
    (record.ended_at - began)
        .to_std()
        .expect("ended after it began")
}

/// The `max_drain_time` of the test whose neighbour ends by itself: far
/// past the end of the neighbour, so the kill comes when only the stuck
/// task remains.
const DRAIN_PAST_THE_NEIGHBOUR_MICROS: u64 = 40_000_000;

/// The pause of a neighbour that ends by itself while its child drains.
const NEIGHBOUR_PAUSE_MICROS: u64 = 8_000_000;

/// A shared thread child whose task passes its timeout drains, and its
/// slot boots a replacement child meanwhile: a task sent while the child
/// drains runs on the replacement and ends before the drained child does.
/// The drained child's neighbour goes on to its own end (completed), and
/// the worker kills the child once only the stuck task remains in it, long
/// before its `max_drain_time`: the stuck task ends `TASK_STUCK` (seat end
/// 14) with the signal of the kill. The worker ran two children.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_sent_while_a_shared_child_drains_runs_on_its_replacement_before_the_drained_child_ends(
) {
    let worker = DrainWorker::start(DRAIN_PAST_THE_NEIGHBOUR_MICROS).await;
    let (stuck, neighbour) = worker.drain_a_child(NEIGHBOUR_PAUSE_MICROS).await;
    worker.until_children(2).await;
    let (occupants, stuck_occupants) =
        super::closing_drain_tests::until_health_child(&worker.pool, ChildState::Draining, 1).await;
    assert_eq!(
        (occupants, stuck_occupants),
        (2, 1),
        "the drained child shows DRAINING"
    );
    let new = worker
        .send(NEIGHBOUR_BLOCKING_TASK, SHORT_PAUSE_MICROS)
        .await;

    let new_end = ended_run(&worker.pool, new).await;
    assert_eq!(new_end.outcome, RunEndKind::Completed);
    assert!(
        !worker.has_ended(stuck).await,
        "the new task ended while the drained child still held its stuck task"
    );
    let neighbour_end = ended_run(&worker.pool, neighbour).await;
    let stuck_end = ended_run(&worker.pool, stuck).await;
    assert_eq!(neighbour_end.outcome, RunEndKind::Completed);
    assert!(new_end.ended_at < neighbour_end.ended_at);
    // The kill waits for the body of the neighbour, not for the write of its end: the two
    // ends can be stored in either order.
    let neighbour_began = neighbour_end.began_at.expect("the neighbour began");
    assert!(
        stuck_end.ended_at >= neighbour_began + Duration::from_micros(NEIGHBOUR_PAUSE_MICROS),
        "the child was killed while its neighbour still ran: the neighbour began at \
         {neighbour_began}, the stuck task ended at {}",
        stuck_end.ended_at
    );
    assert_killed_with(&stuck_end, SeatEndCode::StuckChildKilled, "TASK_STUCK");
    assert!(
        held(&stuck_end) < Duration::from_micros(DRAIN_PAST_THE_NEIGHBOUR_MICROS / 2),
        "the kill came when only the stuck task remained: {:?}",
        held(&stuck_end)
    );
    assert_eq!(
        worker.stop().await,
        2,
        "the drained child and its replacement"
    );
}

/// The `max_drain_time` of the boot failure test: the neighbour still has
/// time at it, so the kill at it ends the neighbour.
const DRAIN_PAST_THE_REBOOT_MICROS: u64 = 8_000_000;

/// The replacement of a draining shared child ends before it is ready: the
/// slot boots it again by the boot rules (one counted attempt, a retry
/// after the retry delay), and the drain goes on unchanged meanwhile. A task
/// sent then runs on the second replacement before the drained child ends;
/// at the `max_drain_time` the worker kills the drained child, its stuck
/// task ends `TASK_STUCK` (seat end 14) and its neighbour `NEIGHBOUR_STUCK`
/// (seat end 21), both with the signal of the kill. The pools do not fail,
/// and the worker stops clean after three children.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_that_fails_to_boot_while_its_slot_drains_is_booted_again_and_the_drain_goes_on(
) {
    let worker = DrainWorker::start(DRAIN_PAST_THE_REBOOT_MICROS).await;
    fail_the_next_boot(worker.pid_directory.path());
    let (stuck, neighbour) = worker.drain_a_child(PAUSE_PAST_EVERY_BOUND_MICROS).await;
    worker.until_children(3).await;
    assert!(
        !next_boot_still_fails(worker.pid_directory.path()),
        "the first replacement took the boot failure"
    );
    let new = worker
        .send(NEIGHBOUR_BLOCKING_TASK, SHORT_PAUSE_MICROS)
        .await;

    let new_end = ended_run(&worker.pool, new).await;
    assert_eq!(new_end.outcome, RunEndKind::Completed);
    let stuck_end = ended_run(&worker.pool, stuck).await;
    let neighbour_end = ended_run(&worker.pool, neighbour).await;
    assert!(new_end.ended_at < stuck_end.ended_at);
    assert_killed_with(&stuck_end, SeatEndCode::StuckChildKilled, "TASK_STUCK");
    assert_killed_with(
        &neighbour_end,
        SeatEndCode::KilledAsNeighbourOfStuckOccupant,
        "NEIGHBOUR_STUCK",
    );
    assert!(
        held(&neighbour_end) >= Duration::from_micros(DRAIN_PAST_THE_REBOOT_MICROS),
        "the neighbour ended at the max drain time: {:?}",
        held(&neighbour_end)
    );
    assert_eq!(
        worker.stop().await,
        3,
        "the drained child, the replacement that failed, and its next boot"
    );
}

/// The `max_drain_time` of the test of two draining children: long enough
/// that the second child drains while the first still does.
const DRAIN_OF_TWO_CHILDREN_MICROS: u64 = 12_000_000;

/// A shared thread child drains, and its replacement drains too while the
/// first still drains: every closed child drains in its own task, so the
/// slot boots the third child at once, before the first draining child ends.
/// Each drained child is killed at its own `max_drain_time` with its stuck
/// task (`TASK_STUCK`) and its neighbour (`NEIGHBOUR_STUCK`). The four runs of
/// the two draining children hold the four seats of the worker: a fifth run
/// begins only after the first child is gone, although the third child is open.
/// The number of live children is bounded by the spawner's child-process limit
/// (`MAX_LIVE_CHILDREN`), which the spawner's own tests pin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_drains_while_another_child_of_its_slot_drains_gets_its_replacement_at_once() {
    let worker = DrainWorker::start(DRAIN_OF_TWO_CHILDREN_MICROS).await;
    let (first_stuck, first_neighbour) = worker.drain_a_child(PAUSE_PAST_EVERY_BOUND_MICROS).await;
    worker.until_children(2).await;
    let (second_stuck, second_neighbour) =
        worker.drain_a_child(PAUSE_PAST_EVERY_BOUND_MICROS).await;
    let second_began = std::time::Instant::now();
    worker.until_children(3).await;
    let fifth = worker
        .send(NEIGHBOUR_BLOCKING_TASK, SHORT_PAUSE_MICROS)
        .await;

    assert!(
        !worker.has_ended(first_stuck).await,
        "the first child still drains when the third child is up"
    );
    assert!(
        second_began.elapsed() < Duration::from_micros(DRAIN_OF_TWO_CHILDREN_MICROS),
        "the third child booted before the first drained child's kill: {:?}",
        second_began.elapsed()
    );
    for (stuck, neighbour) in [
        (first_stuck, first_neighbour),
        (second_stuck, second_neighbour),
    ] {
        let stuck_end = ended_run(&worker.pool, stuck).await;
        let neighbour_end = ended_run(&worker.pool, neighbour).await;
        assert_killed_with(&stuck_end, SeatEndCode::StuckChildKilled, "TASK_STUCK");
        assert_killed_with(
            &neighbour_end,
            SeatEndCode::KilledAsNeighbourOfStuckOccupant,
            "NEIGHBOUR_STUCK",
        );
        assert!(
            held(&stuck_end) >= Duration::from_micros(DRAIN_OF_TWO_CHILDREN_MICROS),
            "each child was killed at its own max drain time: {:?}",
            held(&stuck_end)
        );
    }
    let first_began = ended_run(&worker.pool, first_stuck).await.began_at;
    let fifth_end = ended_run(&worker.pool, fifth).await;
    assert_eq!(fifth_end.outcome, RunEndKind::Completed);
    let waited = fifth_end.began_at.expect("the fifth run began")
        - first_began.expect("the first stuck run began");
    assert!(
        waited.to_std().expect("it began later")
            >= Duration::from_micros(DRAIN_OF_TWO_CHILDREN_MICROS),
        "the fifth run waited for a seat of the first drained child: {waited}"
    );
    assert_eq!(worker.stop().await, 3);
}
