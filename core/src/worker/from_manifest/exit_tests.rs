//! The exits of children and the claim of a worker built from a manifest,
//! on PostgreSQL 18.2 with scripted children (real processes): a shared
//! child that dies with two occupants records one incident and sends both
//! runs solo to the `ISOLATED` route; a draining child is killed at its
//! `max_drain_time`, and its stuck run and its neighbour end with their
//! seat ends; a worker with a claim-ahead option holds waiting tasks up to
//! its budget; a task of 100 attempts runs. Pure tests of the registration
//! codes and the claim-ahead room. Each graceful stop leaves no child
//! process.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use uuid::Uuid;

use super::boot::{plan_of, registration_of};
use super::serve::{claim_ahead_room, Doorbell, NeedsASeat, SeatDemand, UnclaimedDue};
use super::serve_tests::RunningWorker;
use super::tests::{
    definitions, ended_run, registered_class, task_class, until, worker_document_on, BOOT_WAIT,
    END_WAIT, POLL, TASK_NAME,
};
use super::*;
use crate::worker::executor::slots::scripted::{
    child_answering_every_run, child_holding_its_first_run, process_ended,
    shared_child_dying_with_its_runs, shared_child_with_a_stuck_run, stuck_run_log,
};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{
    engine_written_error_codes, ChildProcessExitKind, RunEndKind, SeatEndCode,
};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::declarations::{TaskKind, TaskOptionsSpec};
use perennial_core_model::core::served_app::ServedApp;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::TestDatabase;

/// The `max_drain_time` of the draining test: far below the timeout of its
/// tasks ([`SHARED_TIMEOUT_MICROS`]), so the kill at it is the drain kill.
const MAX_DRAIN_TIME_MICROS: u64 = 1_500_000;
/// The timeout of each shared task of the tests.
const SHARED_TIMEOUT_MICROS: u64 = 60_000_000;
/// The longest wait for a state of the attempt queue.
const STATE_WAIT: Duration = Duration::from_secs(60);
/// How long a held count of the claim-ahead test is watched for growth.
const HELD_WATCH: Duration = Duration::from_secs(2);

/// A profile of one shared async child of 2 seats that drains for at most
/// `max_drain_time_micros`.
fn one_shared_async_child(max_drain_time_micros: u64) -> Value {
    json!({
        "isolated": {"kind": "NO_CHILDREN"},
        "shared_async": {
            "kind": "CHILDREN",
            "count": 1,
            "seats": 2,
            "recycle": {"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}},
            "pool": {"min_size": 0, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
            "executor": {"kind": "THREADS", "threads": 1},
            "max_drain_time_micros": max_drain_time_micros,
            "database_step_connections": 0
        },
        "shared_thread": {"kind": "NO_CHILDREN"},
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": 2},
            "claimed_per_worker": {"kind": "NO_LIMIT"}
        },
        "drain_timeout_micros": 5_000_000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED"
    })
}

/// The manifest of [`worker_document_on`] whose every profile is `profile`
/// and whose task runs in `execution`, with the claim-ahead option
/// `prefetch_buffer`.
pub(super) fn manifest_with(
    url: &str,
    command: &ChildCommand,
    profile: &Value,
    _execution: &str,
    prefetch_buffer: u32,
) -> WorkerManifest {
    let mut document = worker_document_on(url, command);
    let Some(profiles) = document["profiles"].as_object_mut() else {
        panic!("the manifest has its profiles");
    };
    for named in profiles.values_mut() {
        *named = profile.clone();
    }
    document["claim"]["prefetch_buffer"] = json!(prefetch_buffer);
    parsed(&document)
}

/// The definitions of [`definitions`] whose task runs in `mode` with the
/// stored options `options`.
fn definitions_with(mode: ExecutionMode, options: &str) -> AppDefinitions {
    let mut definitions = definitions();
    for task in &mut definitions.tasks {
        task.set_execution_mode(mode);
        task.options = TaskOptionsSpec::from_encoded(options.as_bytes().to_vec());
        assert_eq!(task.kind(), TaskKind::Queued);
    }
    definitions
}

/// The stored options of a shared async task with the retry policy
/// `retry_policy` (JSON text).
fn shared_async_options(retry_policy: &str) -> String {
    format!(
        r#"{{"retry_policy":{retry_policy},"good_until":null,"timeout_micros":{SHARED_TIMEOUT_MICROS},"execution":"SHARED_ASYNC","cancel_grace_micros":1000000}}"#
    )
}

/// Sends `count` tasks of [`TASK_NAME`] of `max_attempts` attempts each,
/// once the partitions of `class` are open.
pub(super) async fn send_tasks(
    pool: &CorePool,
    class: i16,
    count: usize,
    max_attempts: i16,
) -> Vec<Uuid> {
    let mut sent = Vec::with_capacity(count);
    for n in 0..count {
        let mut item = TaskSendItem::new(TASK_NAME, class, format!(r#"{{"n":{n}}}"#).into_bytes());
        item.max_attempts = max_attempts;
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let outcome = tokio::time::timeout(BOOT_WAIT, async {
            loop {
                match send_task(
                    pool,
                    StatementLog::Off,
                    NoticeDrain::LeaveInOutbox,
                    &prepared,
                    SendMode::Fresh,
                )
                .await
                {
                    Err(SendTaskError::IdRangeNotOpen { .. }) => tokio::time::sleep(POLL).await,
                    other => break other.expect("the send writes"),
                }
            }
        })
        .await
        .expect("the partitions open within the boot wait");
        match outcome.item {
            SendItemOutcome::Sent { task_run_id, .. } => sent.push(task_run_id),
            other => panic!("expected Sent, got {other:?}"),
        }
    }
    sent
}

/// The pids that the children of a test appended to `pid_file`.
pub(super) fn recorded_pids(pid_file: &Path) -> Vec<libc::pid_t> {
    std::fs::read_to_string(pid_file)
        .expect("a child wrote its pid")
        .lines()
        .map(|line| line.trim().parse().expect("a pid"))
        .collect()
}

/// The count of the first column of `sql` with `ids` as `$1`.
pub(super) async fn count_of(database: &TestDatabase, sql: &str, ids: &[Uuid]) -> i64 {
    database
        .client()
        .query_one(sql, &[&ids])
        .await
        .expect("read the count")
        .get(0)
}

/// Waits until `sql` with `ids` as `$1` counts `expected`.
pub(super) async fn until_count(
    database: &TestDatabase,
    what: &str,
    sql: &str,
    ids: &[Uuid],
    expected: i64,
) {
    until(what, STATE_WAIT, || async move {
        count_of(database, sql, ids).await == expected
    })
    .await;
}

/// A shared child that dies by a signal with two occupants is one
/// unexplained death: one incident row names both suspects, each attempt
/// ends `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` (seat end 11) with the
/// signal, and each run retries solo on the `ISOLATED` route of its queue
/// with suspect count 1 (its retry policy names the code), where this
/// worker of shared children does not claim it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_child_that_dies_with_two_occupants_records_one_incident_and_puts_both_on_probation(
) {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command = shared_child_dying_with_its_runs(Path::new(&pid_file), 2);
    let profile = one_shared_async_child(15_000_000);
    let manifest = manifest_with(database.url(), &command, &profile, "SHARED_ASYNC", 0);
    let retry = r#"{"max_retries":2,"intervals_micros":[1000000,1000000],"backoff_strategy":"fixed","jitter_percent":0,"max_delay_micros":null,"retry_for":["ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"]}"#;
    let definitions = definitions_with(ExecutionMode::SharedAsync, &shared_async_options(retry));
    let worker = RunningWorker::start(manifest, definitions);

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let ids = send_tasks(&pool, class, 2, 3).await;
    pool.close();
    until_count(
        &database,
        "both runs wait solo on the ISOLATED route",
        "SELECT count(*) FROM perennial.perennial_attempt_queue q \
         JOIN perennial.perennial_claim_routes r ON r.route_id = q.route_id \
         WHERE q.task_run_id = ANY($1) AND q.state = 1 AND q.attempt = 2 \
           AND q.suspect_count = 1 AND r.execution_mode = 1",
        &ids,
        2,
    )
    .await;
    let lost: Vec<(i16, Option<i16>, Option<i32>, String)> = database
        .client()
        .query(
            "SELECT s.ended_how, s.exit_kind, s.exit_value, c.code \
             FROM perennial.perennial_task_run_superseded_attempts s \
             JOIN perennial.perennial_error_codes c ON c.error_code_id = s.error_code_id \
             WHERE s.task_run_id = ANY($1)",
            &[&ids],
        )
        .await
        .expect("read the superseded attempts")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect();
    let suspect = (
        11,
        Some(1),
        Some(9),
        "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS".to_owned(),
    );
    assert_eq!(lost, vec![suspect.clone(), suspect]);
    let incidents: Vec<(i16, i16, i16, Option<i32>)> = database
        .client()
        .query(
            "SELECT suspect_count, execution_mode, exit_kind, exit_value \
             FROM perennial.perennial_child_process_incidents",
            &[],
        )
        .await
        .expect("read the incidents")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect();
    assert_eq!(incidents, vec![(2, 2, 1, Some(9))]);

    let _stopped = worker.stop().await;
    for pid in recorded_pids(Path::new(&pid_file)) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
    database.drop().await;
}

/// A shared child whose run is reported stuck drains: it takes no new run,
/// and the worker kills it at its `max_drain_time` while its neighbour
/// still has time. The stuck run ends `TASK_STUCK` (seat end 14) and the
/// neighbour `NEIGHBOUR_STUCK` (seat end 21), both with the kill's signal,
/// long before the 60 s timeout of the tasks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_draining_child_is_killed_at_its_max_drain_time_and_its_occupants_end_with_their_seat_ends(
) {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("children.pids");
    let command = shared_child_with_a_stuck_run(Path::new(&pid_file));
    let profile = one_shared_async_child(MAX_DRAIN_TIME_MICROS);
    let manifest = manifest_with(database.url(), &command, &profile, "SHARED_ASYNC", 0);
    let definitions = definitions_with(ExecutionMode::SharedAsync, &shared_async_options("null"));
    let worker = RunningWorker::start(manifest, definitions);

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let sent_at = Instant::now();
    let ids = send_tasks(&pool, class, 2, 1).await;
    let first = ended_run(&pool, ids[0]).await;
    let second = ended_run(&pool, ids[1]).await;
    pool.close();
    assert!(
        sent_at.elapsed() < Duration::from_micros(SHARED_TIMEOUT_MICROS / 2),
        "the runs ended at the drain kill, not at their timeout"
    );
    let stuck: Uuid = std::fs::read_to_string(stuck_run_log(Path::new(&pid_file)))
        .expect("the child named its stuck run")
        .trim()
        .parse()
        .expect("a task run id");
    for record in [&first, &second] {
        assert_eq!(record.outcome, RunEndKind::Failed);
        assert_eq!(
            record.exit_kind,
            Some(ChildProcessExitKind::OsSignal),
            "an OS signal"
        );
        assert_eq!(record.exit_value, Some(9), "SIGKILL");
        let expected = match record.task_run_id == stuck {
            true => (Some(SeatEndCode::StuckChildKilled), Some("TASK_STUCK")),
            false => (
                Some(SeatEndCode::KilledAsNeighbourOfStuckOccupant),
                Some("NEIGHBOUR_STUCK"),
            ),
        };
        assert_eq!(
            (record.ended_how, record.error_code.as_deref()),
            expected,
            "{}",
            record.task_run_id
        );
    }

    let _stopped = worker.stop().await;
    for pid in recorded_pids(Path::new(&pid_file)) {
        assert!(process_ended(pid), "the child {pid} ended");
    }
    database.drop().await;
}

/// A worker of one isolated child with a claim-ahead option of 2 holds 3
/// attempts and no more: one begun on its child, two claimed and not begun
/// while the seat is taken, while 2 more tasks wait in the queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_ahead_worker_holds_waiting_tasks_up_to_its_budget() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_holding_its_first_run(Path::new(&pid_file));
    let mut profile = super::tests::one_isolated_child();
    profile["claim"]["per_queue_per_pass"] = json!({"kind": "TASKS", "tasks": 3});
    let manifest = manifest_with(database.url(), &command, &profile, "ISOLATED", 2);
    let worker = RunningWorker::start(manifest, definitions());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let ids = send_tasks(&pool, class, 5, 1).await;
    pool.close();
    let begun = "SELECT count(*) FROM perennial.perennial_attempt_queue \
                 WHERE task_run_id = ANY($1) AND state = 3";
    let claimed = "SELECT count(*) FROM perennial.perennial_attempt_queue \
                   WHERE task_run_id = ANY($1) AND state = 2";
    let waiting = "SELECT count(*) FROM perennial.perennial_attempt_queue \
                   WHERE task_run_id = ANY($1) AND state = 1";
    until_count(
        &database,
        "the worker holds 2 claimed attempts",
        claimed,
        &ids,
        2,
    )
    .await;
    let watched = Instant::now();
    while watched.elapsed() < HELD_WATCH {
        assert_eq!(count_of(&database, begun, &ids).await, 1, "one on the seat");
        assert_eq!(
            count_of(&database, claimed, &ids).await,
            2,
            "held at the budget"
        );
        tokio::time::sleep(POLL).await;
    }
    assert_eq!(count_of(&database, waiting, &ids).await, 2);

    let _stopped = worker.stop().await;
    let pid = super::tests::recorded_pid(Path::new(&pid_file));
    assert!(process_ended(pid), "the child {pid} ended");
    database.drop().await;
}

/// A profile of one isolated child, one shared async child of 4 seats and
/// one shared thread child of 2 seats, with the claim of up to 7 tasks for
/// each queue and pass.
fn mixed_profile_of_seven_seats() -> Value {
    let recycle = json!({"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}});
    json!({
        "isolated": {
            "kind": "CHILDREN",
            "count": 1,
            "recycle": recycle,
            "pool": {"min_size": 0, "max_size": 1, "pre_ping": false}
        },
        "shared_async": {
            "kind": "CHILDREN",
            "count": 1,
            "seats": 4,
            "recycle": recycle,
            "pool": {"min_size": 0, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
            "executor": {"kind": "THREADS", "threads": 1},
            "max_drain_time_micros": 15_000_000,
            "database_step_connections": 0
        },
        "shared_thread": {
            "kind": "CHILDREN",
            "count": 1,
            "seats": 2,
            "recycle": recycle,
            "pool": {"min_size": 0, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
            "max_drain_time_micros": 15_000_000,
            "database_step_connections": 0
        },
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": 7},
            "claimed_per_worker": {"kind": "NO_LIMIT"}
        },
        "drain_timeout_micros": 5_000_000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED"
    })
}

/// A worker of 1 isolated seat, 4 shared async seats and 2 shared thread
/// seats, with no claim-ahead option, with 7 isolated runs waiting, claims
/// exactly 1 of them: the free seats of the isolated mode, not the free
/// seats of every mode. The other 6 stay waiting, free for another worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mixed_worker_claims_the_free_seats_of_each_mode_not_the_sum_of_all_modes() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_holding_its_first_run(Path::new(&pid_file));
    let profile = mixed_profile_of_seven_seats();
    let manifest = manifest_with(database.url(), &command, &profile, "ISOLATED", 0);
    let worker = RunningWorker::start(manifest, definitions());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let ids = send_tasks(&pool, class, 7, 1).await;
    pool.close();
    let begun = "SELECT count(*) FROM perennial.perennial_attempt_queue \
                 WHERE task_run_id = ANY($1) AND state = 3";
    let claimed = "SELECT count(*) FROM perennial.perennial_attempt_queue \
                   WHERE task_run_id = ANY($1) AND state = 2";
    let waiting = "SELECT count(*) FROM perennial.perennial_attempt_queue \
                   WHERE task_run_id = ANY($1) AND state = 1";
    until_count(&database, "one run begins on the seat", begun, &ids, 1).await;
    let watched = Instant::now();
    while watched.elapsed() < HELD_WATCH {
        assert_eq!(count_of(&database, begun, &ids).await, 1, "one on the seat");
        assert_eq!(count_of(&database, claimed, &ids).await, 0, "none held");
        assert_eq!(count_of(&database, waiting, &ids).await, 6, "six wait");
        tokio::time::sleep(POLL).await;
    }

    let _stopped = worker.stop().await;
    let pid = super::tests::recorded_pid(Path::new(&pid_file));
    assert!(process_ended(pid), "the child {pid} ended");
    database.drop().await;
}

/// A task of 100 attempts (its run frame carries a retry budget of 99,
/// above the 20 that the frame once held) runs in a child and ends
/// completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_of_one_hundred_attempts_runs_and_ends_completed() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let profile = super::tests::one_isolated_child();
    let manifest = manifest_with(database.url(), &command, &profile, "ISOLATED", 0);
    let worker = RunningWorker::start(manifest, definitions());

    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let ids = send_tasks(&pool, class, 1, 100).await;
    let record = ended_run(&pool, ids[0]).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    let max_attempts: i16 = database
        .client()
        .query_one(
            "SELECT max_attempts FROM perennial.perennial_task_runs WHERE id = $1",
            &[&ids[0]],
        )
        .await
        .expect("read the task run")
        .get(0);
    assert_eq!(max_attempts, 100);

    let _stopped = worker.stop().await;
    let pid = super::tests::recorded_pid(Path::new(&pid_file));
    assert!(process_ended(pid), "the child {pid} ended");
    database.drop().await;
}

/// The registration of a worker declares the app's codes, then each code
/// that the engine writes, once: no app declares a code that only the
/// engine writes.
#[test]
fn the_registration_declares_every_engine_written_code_once() {
    let command = child_answering_every_run(Path::new("/nonexistent/child.pid"), 7);
    let manifest = super::tests::worker_manifest_on("postgresql://u@h/db", &command);
    let mut definitions = definitions();
    definitions.error_codes = vec!["CARD_DECLINED".to_owned(), "TASK_TIMEOUT".to_owned()];
    let plan = plan_of(&manifest, &definitions, &ServedApp::NoClient).expect("a plan");
    let codes = registration_of(&definitions, &plan).error_codes;
    assert_eq!(&codes[..2], ["CARD_DECLINED", "TASK_TIMEOUT"]);
    for code in engine_written_error_codes() {
        assert_eq!(
            codes.iter().filter(|declared| *declared == code).count(),
            1,
            "{code}"
        );
    }
    assert_eq!(codes.len(), engine_written_error_codes().len() + 1);
}

/// The claim takes up to its claim-ahead option past the free seats, less
/// the tasks that already wait past them, and never less than none.
/// A budget needs the seat of a lingering wake-up when attempts wait in
/// its pool past its free seats, or when it had no free seat, a
/// doorbell of one of its task routes rang, and a due attempt of the
/// budget is still unclaimed after the claim turn; a late doorbell with
/// no unclaimed due attempt, a free seat, or no doorbell leaves the
/// linger alone.
#[test]
fn a_full_budget_whose_task_doorbell_rang_needs_the_seat_of_a_lingering_wake_up() {
    let demand = |waiting_past_free, open_seats, doorbell, unclaimed_due| {
        SeatDemand {
            waiting_past_free,
            open_seats,
            doorbell,
            unclaimed_due,
        }
        .needs_a_seat()
    };
    assert_eq!(
        demand(0, 0, Doorbell::Rang, UnclaimedDue::Some),
        NeedsASeat::Yes
    );
    assert_eq!(
        demand(0, 0, Doorbell::Rang, UnclaimedDue::None),
        NeedsASeat::No
    );
    assert_eq!(
        demand(0, 0, Doorbell::Quiet, UnclaimedDue::Some),
        NeedsASeat::No
    );
    assert_eq!(
        demand(0, 1, Doorbell::Rang, UnclaimedDue::Some),
        NeedsASeat::No
    );
    assert_eq!(
        demand(1, 0, Doorbell::Quiet, UnclaimedDue::None),
        NeedsASeat::Yes
    );
    assert_eq!(
        demand(2, 3, Doorbell::Quiet, UnclaimedDue::None),
        NeedsASeat::Yes
    );
}

#[test]
fn the_claim_ahead_room_is_the_option_less_the_tasks_waiting_past_the_free_seats() {
    assert_eq!(claim_ahead_room(0, 0), 0);
    assert_eq!(claim_ahead_room(2, 0), 2);
    assert_eq!(claim_ahead_room(2, 1), 1);
    assert_eq!(claim_ahead_room(2, 2), 0);
    assert_eq!(claim_ahead_room(2, 5), 0);
}

/// A shared group with no `max_drain_time_micros` is refused at the parse of
/// the manifest: the value is required, and `NOT_SET` is no form of it.
#[test]
fn a_shared_group_with_no_max_drain_time_is_refused() {
    let command = child_answering_every_run(Path::new("/nonexistent/child.pid"), 7);
    let mut document = worker_document_on("postgresql://u@h/db", &command);
    let mut profile = one_shared_async_child(1_000);
    let Some(children) = profile["shared_async"].as_object_mut() else {
        panic!("the profile has shared async children");
    };
    let _removed = children.remove("max_drain_time_micros");
    let Some(profiles) = document["profiles"].as_object_mut() else {
        panic!("the manifest has its profiles");
    };
    for named in profiles.values_mut() {
        *named = profile.clone();
    }
    let text = document.to_string();
    assert!(perennial_core_model::worker_manifest::parse_worker_manifest(&text).is_err());
}

/// The start hook of the children is read from the manifest into the init
/// frame: a time limit from 1 ms up, or no hook; a limit of 0 is refused at
/// the parse.
#[test]
fn the_start_hook_of_the_manifest_reaches_the_init_frame_and_a_zero_limit_is_refused() {
    use crate::worker::executor::protocol::StartHookLimit;
    let command = child_answering_every_run(Path::new("/nonexistent/child.pid"), 7);
    let mut document = worker_document_on("postgresql://u@h/db", &command);
    document["child_launch"]["start_hook"] =
        json!({"kind": "START_HOOK", "max_duration_micros": 2_500_000});
    let plan = plan_of(&parsed(&document), &definitions(), &ServedApp::NoClient).expect("a plan");
    match plan.launch.start_hook {
        StartHookLimit::Within(limit) => assert_eq!(limit.get(), 2_500_000),
        StartHookLimit::NoStartHook => panic!("the manifest names a start hook"),
    }
    let plan = plan_of(
        &super::tests::worker_manifest_on("postgresql://u@h/db", &command),
        &definitions(),
        &ServedApp::NoClient,
    )
    .expect("a plan");
    assert_eq!(plan.launch.start_hook, StartHookLimit::NoStartHook);
    document["child_launch"]["start_hook"] =
        json!({"kind": "START_HOOK", "max_duration_micros": 0});
    assert!(
        perennial_core_model::worker_manifest::parse_worker_manifest(&document.to_string())
            .is_err()
    );
}
