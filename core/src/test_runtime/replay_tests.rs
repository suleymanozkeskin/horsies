//! Tests of `replay_test`: the live runs replay with the code of a
//! deploy, with no side effect, and the report predicts the real replay.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::time::Duration;

use uuid::Uuid;

use super::replay_test::{read_only_url, ReplayReport, ReplayTestError, REPLAY_RUNS_MAXIMUM};
use super::tests::{
    code_with, idle, runtime_on, start_flow, workflow_state, ReplayVariant, REPLAY_FLOW,
    REPLAY_FLOW_TWO, SLEEP_LENGTH,
};
use super::*;
use crate::catalog::{QuarantineReason, WorkflowRunState};
use crate::test_support::TestDatabase;

/// A hash of every row of the tables that a replay must not touch.
async fn snapshot(database: &TestDatabase) -> String {
    let tables = [
        "horsies_workflow_runs",
        "horsies_workflow_run_steps",
        "horsies_workflow_run_events",
        "horsies_wake_up_queue",
        "horsies_attempt_queue",
        "horsies_task_runs",
    ];
    let mut parts = Vec::new();
    for table in tables {
        let sql = format!(
            "SELECT coalesce(md5(string_agg(t::text, '|' ORDER BY t::text)), '') \
             FROM horsies.{table} t"
        );
        let row = database.client().query_one(&sql, &[]).await.expect("hash");
        parts.push(row.get::<_, String>(0));
    }
    parts.join("/")
}

/// Starts `count` runs of each replay flow and lets them reach their sleep.
async fn live_runs(runtime: &TestRuntime, count: usize) -> Vec<(String, Uuid)> {
    let mut runs = Vec::new();
    for flow in [REPLAY_FLOW, REPLAY_FLOW_TWO] {
        for _ in 0..count {
            runs.push((flow.to_owned(), start_flow(runtime, flow).await));
        }
    }
    idle(runtime).await;
    runs
}

fn sampled(report: &ReplayReport) -> BTreeSet<Uuid> {
    report
        .groups
        .iter()
        .flat_map(|group| group.runs.iter().copied())
        .collect()
}

async fn replay(runtime: &TestRuntime, max_runs: u32) -> ReplayReport {
    match runtime.replay_test(max_runs).await {
        Ok(report) => report,
        Err(error) => panic!("the replay test failed: {error}"),
    }
}

/// The replay reports the runs that a reorder would quarantine, grouped, and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_test_zero_side_effects_and_grouped_diff() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let runs = live_runs(&runtime, 3).await;
    assert!(
        replay(&runtime, 100).await.clean(),
        "the recorded code replays clean"
    );
    // A run that has recorded no step yet: its first call is a new step.
    // The replay stops there; it does not write the step.
    let _unstarted = start_flow(&runtime, REPLAY_FLOW).await;
    let before_new_step = snapshot(&database).await;
    let at_new_step = replay(&runtime, 100).await;
    assert!(
        at_new_step.clean(),
        "a new step is no difference and no failure: {at_new_step:?}"
    );
    assert_eq!(at_new_step.tested, 7);
    assert_eq!(
        snapshot(&database).await,
        before_new_step,
        "the replay wrote no new step"
    );
    runtime.deploy(code_with(ReplayVariant::Reordered, ReplayVariant::Recorded));
    let before = snapshot(&database).await;
    let report = replay(&runtime, 100).await;
    assert_eq!(
        snapshot(&database).await,
        before,
        "the replay wrote nothing"
    );
    assert_eq!(report.tested, 7);
    assert_eq!(report.not_tested, 0);
    assert_eq!(
        report.groups.len(),
        1,
        "one workflow, version, position and difference"
    );
    let group = &report.groups[0];
    assert_eq!(group.workflow_name, REPLAY_FLOW);
    assert_eq!(group.workflow_version, 1);
    assert_eq!(group.reason, QuarantineReason::JournalMismatch);
    assert_eq!(group.total, 3);
    let expected: BTreeSet<Uuid> = runs
        .iter()
        .filter(|(flow, _)| flow == REPLAY_FLOW)
        .map(|(_, id)| *id)
        .collect();
    assert_eq!(sampled(&report), expected);
    assert!(!report.clean());
    runtime.close().await.expect("close");
}

/// Every session of the replay pool refuses a write: the URL of the pool
/// carries the read only option.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_of_the_replay_pool_refuses_a_write() {
    let database = TestDatabase::create_empty().await;
    let client = crate::test_support::connect(&read_only_url(database.url())).await;
    let refused = client
        .batch_execute("CREATE TABLE horsies.horsies_replay_write_probe (x integer)")
        .await
        .expect_err("a write on a read only session");
    assert_eq!(
        refused.code(),
        Some(&tokio_postgres::error::SqlState::READ_ONLY_SQL_TRANSACTION),
        "{refused}"
    );
}

/// A changed step input and a journal mismatch are two groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_test_separates_input_change_vs_mismatch() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let _runs = live_runs(&runtime, 2).await;
    runtime.deploy(code_with(
        ReplayVariant::Reordered,
        ReplayVariant::InputChanged,
    ));
    let report = replay(&runtime, 100).await;
    let reasons: BTreeSet<_> = report
        .groups
        .iter()
        .map(|group| (group.workflow_name.clone(), group.reason.to_db_code()))
        .collect();
    let expected: BTreeSet<_> = [
        (
            REPLAY_FLOW.to_owned(),
            QuarantineReason::JournalMismatch.to_db_code(),
        ),
        (
            REPLAY_FLOW_TWO.to_owned(),
            QuarantineReason::StepInputChanged.to_db_code(),
        ),
    ]
    .into_iter()
    .collect();
    assert_eq!(reasons, expected);
    runtime.deploy(code_with(ReplayVariant::Raises, ReplayVariant::Recorded));
    let raising = replay(&runtime, 100).await;
    assert_eq!(raising.groups.len(), 1);
    assert_eq!(
        raising.groups[0].reason,
        QuarantineReason::WorkflowCodeRaised
    );
    runtime.close().await.expect("close");
}

/// The runs that the replay reports are the runs that the real wake-ups quarantine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_test_soundness_matches_real_replay() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let runs = live_runs(&runtime, 2).await;
    runtime.deploy(code_with(ReplayVariant::Reordered, ReplayVariant::Recorded));
    let reported = sampled(&replay(&runtime, 100).await);
    runtime
        .clock()
        .advance(SLEEP_LENGTH + Duration::from_secs(1))
        .await
        .expect("advance past the sleeps");
    idle(&runtime).await;
    let mut quarantined = BTreeSet::new();
    for (_flow, run) in &runs {
        let state = workflow_state(&database, *run).await;
        match state == WorkflowRunState::Quarantined {
            true => {
                let _new = quarantined.insert(*run);
            }
            false => assert_eq!(state, WorkflowRunState::Completed, "run {run}"),
        }
    }
    assert_eq!(quarantined, reported, "the predicted set is the real set");
    assert!(!reported.is_empty());
    runtime.close().await.expect("close");
}

/// `max_runs` bounds the sample, and the rest is counted as not tested.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_test_bounded_sample_and_all() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let _runs = live_runs(&runtime, 3).await;
    let sample = replay(&runtime, 4).await;
    assert_eq!((sample.tested, sample.not_tested), (4, 2));
    assert!(!sample.clean(), "a sample is not every live run");
    let all = replay(&runtime, 6).await;
    assert_eq!((all.tested, all.not_tested), (6, 0));
    assert!(all.clean());
    for refused in [0, REPLAY_RUNS_MAXIMUM + 1] {
        assert!(matches!(
            runtime.replay_test(refused).await,
            Err(ReplayTestError::MaxRunsOutOfRange { .. })
        ));
    }
    runtime.close().await.expect("close");
}
