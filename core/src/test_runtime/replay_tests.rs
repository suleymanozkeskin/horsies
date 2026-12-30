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
use std::sync::{OnceLock, Weak};
use std::time::Duration;

use uuid::Uuid;

use super::tests::{
    code_of, code_with, idle, runtime_on, start_flow, workflow_state, ReplayVariant, REPLAY_FLOW,
    REPLAY_FLOW_TWO, SLEEP_LENGTH,
};
use super::*;
use crate::live_check::replay_test::{ReplayReport, REPLAY_RUNS_MAXIMUM};
use perennial_core_durable::host::{DurableBody, DurableBodyFuture, DurableContextHandle};
use perennial_core_model::catalog::{InvalidCallCode, WorkflowRunState};
use perennial_core_model::refusal::{CallField, RefusalKind};
use perennial_core_store::test_support::TestDatabase;

/// A hash of every row of the tables that a replay must not touch.
async fn snapshot(database: &TestDatabase) -> String {
    let tables = [
        "perennial_workflow_runs",
        "perennial_workflow_run_steps",
        "perennial_workflow_run_events",
        "perennial_wake_up_queue",
        "perennial_attempt_queue",
        "perennial_task_runs",
    ];
    let mut parts = Vec::new();
    for table in tables {
        let sql = format!(
            "SELECT coalesce(md5(string_agg(t::text, '|' ORDER BY t::text)), '') \
             FROM perennial.{table} t"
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
        Err(error) => panic!("the replay test failed: {error:?}"),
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
    assert!(
        !group.first_difference.is_empty(),
        "the group names its first difference"
    );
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

/// A body that asks for the code of its runtime when it is dropped, as a body
/// of a host can.
struct AsksForTheCodeAtItsDrop {
    runtime: Weak<TestRuntime>,
    was_free: Arc<OnceLock<bool>>,
}

impl DurableBody for AsksForTheCodeAtItsDrop {
    fn run(&self, _context: DurableContextHandle) -> DurableBodyFuture {
        unreachable!("the test starts no run of this body")
    }
}

impl Drop for AsksForTheCodeAtItsDrop {
    fn drop(&mut self) {
        let runtime = self
            .runtime
            .upgrade()
            .expect("the deploy runs on the runtime");
        self.was_free
            .set(runtime.code.try_lock().is_ok())
            .expect("a body drops one time");
    }
}

/// A deploy drops the bodies of the code before it when its lock is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deploy_drops_the_earlier_bodies_after_its_lock() {
    let database = TestDatabase::create_empty().await;
    let runtime = Arc::new(runtime_on(&database).await);
    let was_free = Arc::new(OnceLock::new());
    runtime.deploy(code_of(
        REPLAY_FLOW,
        Arc::new(AsksForTheCodeAtItsDrop {
            runtime: Arc::downgrade(&runtime),
            was_free: Arc::clone(&was_free),
        }),
    ));
    assert_eq!(was_free.get(), None, "the runtime holds the body");
    runtime.deploy(code_with(ReplayVariant::Recorded, ReplayVariant::Recorded));
    assert_eq!(was_free.get(), Some(&true));
    let runtime = Arc::into_inner(runtime).expect("the test holds the runtime alone");
    runtime.close().await.expect("close");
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
    let names: BTreeSet<_> = report
        .groups
        .iter()
        .map(|group| group.workflow_name.clone())
        .collect();
    let expected: BTreeSet<_> = [REPLAY_FLOW.to_owned(), REPLAY_FLOW_TWO.to_owned()]
        .into_iter()
        .collect();
    assert_eq!(names, expected);
    let texts: BTreeSet<_> = report
        .groups
        .iter()
        .map(|group| group.first_difference.clone())
        .collect();
    assert_eq!(
        texts.len(),
        2,
        "a reorder and a changed input differ in their text"
    );
    runtime.deploy(code_with(ReplayVariant::Raises, ReplayVariant::Recorded));
    let raising = replay(&runtime, 100).await;
    assert_eq!(raising.groups.len(), 1);
    assert_eq!(raising.groups[0].workflow_name, REPLAY_FLOW);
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
    for max_runs in [0, REPLAY_RUNS_MAXIMUM + 1] {
        let refusal = runtime
            .replay_test(max_runs)
            .await
            .expect_err("a count outside its bounds is refused");
        assert!(matches!(
            refusal.kind,
            RefusalKind::InvalidCall {
                code: InvalidCallCode::CountOutOfRange,
                field: CallField::MaxRuns
            }
        ));
    }
    runtime.close().await.expect("close");
}
