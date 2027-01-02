//! How many statements a served worker with the shipped intervals sends while it has nothing
//! to do. The list of its statements is closed: one that is not in [`LOOPS`] fails the test.
//!
//! The test runs in a process of its own: the count holds every pool of the process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};

use super::serve_tests::{
    assert_nothing_left, assert_stopped_clean, send_owed_notices, RunningWorker,
};
use super::tests::{definitions, ended_run, registered_class, send_when_open, worker_document_on};
use crate::worker::executor::slots::scripted::child_answering_every_run;
use perennial_core_db::db::sent_statements;
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::config::recovery::RecoveryConfig;
use perennial_core_model::core::defaults::PURGE_PASS_INTERVAL_SECS;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::registries::REGISTRY_REFRESH_INTERVAL;
use perennial_core_store::test_support::TestDatabase;

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("worker::from_manifest::idle_count_tests", "ic_");

/// What a loop sends in one turn, and how often its turn comes.
struct IdleLoop {
    period: Duration,
    statements: &'static [(&'static str, u32)],
}

const BEAT: Duration =
    Duration::from_micros(perennial_core_model::core::defaults::DEFAULT_BEAT_INTERVAL_MICROS);

/// The beat, the recovery turn with its maintenance and sweeps, and the worker state. The
/// shipped check interval and snapshot interval are equal to the beat interval. Each statement
/// of it must be seen, so the test proves that the loop had its turn.
const BEAT_AND_RECOVERY: IdleLoop = IdleLoop {
    period: BEAT,
    statements: &[
        ("begin", 7),
        ("commit", 3),
        ("rollback", 4),
        ("change_waiters_take_oldest_notices", 1),
        // The expired claims of attempts and of wake-ups: a transaction each. The permits that one
        // returns are its last locks, so the other cannot run in the same transaction.
        ("expiry_expire_attempt_claims", 1),
        ("expiry_expire_wake_up_claims", 1),
        ("expiry_scan_expired_deadlines", 1),
        ("expiry_scan_expired_wake_up_deadlines", 1),
        ("feed_health_read_pending", 1),
        ("graph_shape_sweep_lock_unused", 1),
        ("insert_worker_state_snapshot", 1),
        ("partition_close_candidates", 1),
        ("partition_current_utc_date", 1),
        ("partition_ddl_try_transaction_lock", 1),
        ("partition_drop_candidates", 1),
        ("partition_feed_counter_exists", 2),
        ("partition_feed_drop_decision", 1),
        ("partition_feed_make_leaf", 1),
        ("partition_find_unanalyzed_grown_leaves", 1),
        ("partition_list_detaching_feed_leaves", 1),
        ("partition_list_open_ranges", 1),
        ("partition_list_retention_classes", 2),
        ("partition_read_attached_partitions", 1),
        ("partition_read_ranges_of_windows", 1),
        ("paused_queue_timers_scan", 1),
        ("read_live_workers", 1),
        // The drop pass writes the time that retention counts. The purge pass does too.
        ("retention_count_time", 1),
        ("run_limit_list_pending_growths", 1),
        ("run_limit_scan_due_state7_batch", 1),
        ("run_limit_scan_due_state7_wake_up_batch", 1),
        ("run_limit_scan_idle_keys", 1),
        ("select_unreaped_workers", 1),
        ("send_owed_notices", 1),
        ("sweep_caller_commands", 1),
        ("sweep_child_process_incidents", 1),
        ("sweep_expired_idempotency_keys", 1),
        ("sweep_operator_commands", 1),
        ("sweep_schedule_fire_refusals", 1),
        ("sweep_worker_states", 1),
        // The tasks of the metric `perennial.tasks.not_shared`.
        ("task_placement_read_not_shared", 1),
        ("write_worker_beat", 1),
    ],
};

/// Every loop that sends a statement while the worker is idle.
const LOOPS: [IdleLoop; 5] = [
    // The look for pending feed groups: the longest time between two looks is one second.
    IdleLoop {
        period: Duration::from_secs(1),
        statements: &[("feed_health_read_pending", 1)],
    },
    // The polls that repair a lost notice. A turn of the claim loop starts one more look for
    // feed groups.
    IdleLoop {
        period: CLAIM_POLL_INTERVAL,
        statements: &[
            ("claims_claim_attempts_simple", 1),
            ("send_owed_notices", 1),
            ("waiting_runs_read_waiting_work", 1),
            ("relay_lock_first_queued_caller_command", 1),
            ("begin", 1),
            ("rollback", 1),
            ("feed_health_read_pending", 1),
        ],
    },
    IdleLoop {
        period: REGISTRY_REFRESH_INTERVAL,
        statements: &[("registry_read_owner", 1)],
    },
    BEAT_AND_RECOVERY,
    IdleLoop {
        period: Duration::from_secs(PURGE_PASS_INTERVAL_SECS),
        statements: &[
            ("purge_candidate_ranges", 1),
            ("purge_read_pinned_ranges", 1),
            ("retention_count_time", 1),
            ("send_owed_notices", 1),
            ("feed_health_read_pending", 1),
        ],
    },
];

/// Once after the first events of a database: one more leaf of the feed is due.
const FIRST_FEED_LEAF: [(&str, u32); 4] = [
    ("begin", 1),
    ("partition_ddl_try_transaction_lock", 1),
    ("partition_feed_make_leaf", 1),
    ("commit", 1),
];

/// Longer than the period of the beat and one poll, so the beat loop has a turn in it.
const WINDOW: Duration = BEAT.saturating_add(CLAIM_POLL_INTERVAL);

/// The most that the loops send of each statement in [`WINDOW`]: a loop has at most one turn
/// more than its period fits into the window. Pure.
fn most_in_the_window() -> BTreeMap<&'static str, u32> {
    let mut most: BTreeMap<&'static str, u32> = FIRST_FEED_LEAF.into_iter().collect();
    for idle_loop in LOOPS {
        let whole_periods = WINDOW.as_micros() / idle_loop.period.as_micros();
        let turns = u32::try_from(whole_periods).expect("a short window") + 1;
        for (statement, in_one_turn) in idle_loop.statements {
            *most.entry(*statement).or_insert(0) += turns * in_one_turn;
        }
    }
    most
}

/// Gives the worker of the manifest text `document` the shipped intervals: the document of the
/// tests has a value of its own in every field.
fn with_the_shipped_intervals(document: &mut Value) {
    let shipped = RecoveryConfig::default();
    let recovery = &mut document["recovery"];
    recovery["beat_interval_micros"] = json!(shipped.beat_interval_micros);
    recovery["self_stop_after_micros"] = json!(shipped.self_stop_after_micros);
    recovery["liveness_margin_micros"] = json!(shipped.liveness_margin_micros);
    recovery["claim_lease_micros"] = json!(shipped.claim_lease_micros);
    recovery["check_interval_micros"] = json!(shipped.check_interval_micros);
    recovery["worker_state_snapshot_interval_micros"] =
        json!(shipped.worker_state_snapshot_interval_micros);
}

/// Above every step that an ended run still causes.
const SETTLED: Duration = Duration::from_secs(3);

/// The statements of a worker in [`WINDOW`], by name, after it ran one task and is idle.
async fn statements_of_an_idle_worker() -> BTreeMap<&'static str, u32> {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), 7);
    let mut document = worker_document_on(database.url(), &command);
    with_the_shipped_intervals(&mut document);
    let worker = RunningWorker::start(parsed(&document), definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let sent = send_when_open(&pool, class, b"{}").await;
    send_owed_notices(&database).await;
    assert_eq!(ended_run(&pool, sent).await.outcome, RunEndKind::Completed);
    pool.close();
    tokio::time::sleep(SETTLED).await;
    let _before_the_window = sent_statements::take();
    tokio::time::sleep(WINDOW).await;
    let counted = sent_statements::take();
    assert_stopped_clean(&worker.stop().await);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
    counted
}

#[test]
fn the_count_runs_in_a_process_of_its_own() {
    OWN_PROCESS.run_module();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_worker_sends_no_more_than_its_loops_need() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let counted = statements_of_an_idle_worker().await;
    let most = most_in_the_window();
    let above: Vec<String> = counted
        .iter()
        .filter(|(name, times)| **times > most.get(*name).copied().unwrap_or(0))
        .map(|(name, times)| format!("{name}: {times}, at most {:?}", most.get(name)))
        .collect();
    assert!(above.is_empty(), "{above:#?}\nall: {counted:#?}");
    let without_a_turn: Vec<&str> = BEAT_AND_RECOVERY
        .statements
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| !counted.contains_key(name))
        .collect();
    assert!(
        without_a_turn.is_empty(),
        "no turn of {without_a_turn:?}\nall: {counted:#?}"
    );
    let total: u32 = counted.values().sum();
    eprintln!("\nIDLE {total} statements in {} s", WINDOW.as_secs());
}
