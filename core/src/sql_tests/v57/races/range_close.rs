//! The race of a range close against the end of a workflow run that starts
//! its run hook. The run end and the start of its run hook are one
//! transaction, and the hook's task run lives in the run tree's id range, so
//! every close probe finds the range held open: by the open run before the
//! end commits, by the hook's entry after it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{Duration as ChronoDuration, Utc};
use uuid::Uuid;

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use perennial_core_durable::durable::graph_steps::GraphWakeUpOutcome;
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::{
    EndHookDeadline, HookTargetSpec, RunLimitBinding, RunLimitDeclaration, RunLimitScope,
    RunLimitWhenFull,
};
use perennial_core_model::core::defaults::LOCK_NS_LIMIT_KEY;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::partition_maintenance::close_eligible_ranges;
use perennial_core_store::history::commands::CloseOptions;
use perennial_core_store::history::identity::keys::whole_limit_key_digest;
use perennial_core_store::history::identity::uuid7::mint_task_id_at;
use perennial_core_store::history::outcomes::RangeCloseOutcome;
use perennial_core_store::test_support::partitions::{
    covered_workflow_range, CoveredWorkflowRange,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};

/// A graph of one task step with the run hook [`HOOK_TASK`].
const HOOKED: &str = "wf.hooked_close";
/// The task of the run hook: limited, so the run end takes its limit key
/// lock before its first in-flight write.
const HOOK_TASK: &str = "t.hook_limited";
/// The run limit of [`HOOK_TASK`].
const HOOK_LIMIT: &str = "races.hook_limit";
/// How old the run's id range is: past its end and the id skew.
const RANGE_AGE_DAYS: i64 = 4;
/// The hour of the range's first day at which the run is born.
const BIRTH_HOUR: i64 = 12;

async fn hooked_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_task(
            HOOK_TASK,
            Some(RunLimitBinding {
                limit_name: HOOK_LIMIT.to_owned(),
                scope: RunLimitScope::WholeLimit,
            }),
        )
        .with_run_limit(RunLimitDeclaration {
            name: HOOK_LIMIT.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(
            WorkflowSpecConfig::graph(HOOKED).with_run_hook(HookTargetSpec::Task {
                task_name: HOOK_TASK.to_owned(),
                deadline: EndHookDeadline::NoDeadline,
            }),
        );
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(HOOKED, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

/// Starts a run of [`HOOKED`] born inside `range`.
async fn start_in(h: &GraphTestHarness, range: &CoveredWorkflowRange) -> Uuid {
    let birth = range
        .lower_date
        .and_hms_opt(0, 0, 0)
        .expect("midnight")
        .and_utc()
        + ChronoDuration::hours(BIRTH_HOUR);
    let run = mint_task_id_at(birth.timestamp_millis()).expect("an id in the range");
    let mut item = WorkflowStartItem::new(HOOKED, None, h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(run);
    let prepared =
        prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start");
    let _started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Repeat,
    )
    .await
    .expect("the start in an open past range");
    run
}

/// Runs a close pass and asserts that it leaves `range` open; `when` names
/// the moment.
async fn assert_held_open(h: &GraphTestHarness, range: &CoveredWorkflowRange, when: &str) {
    let report = close_eligible_ranges(&h.pool, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("the close pass");
    let held = report.outcomes.iter().any(|outcome| match outcome {
        RangeCloseOutcome::LiveWorkRemaining { range_id, .. }
        | RangeCloseOutcome::Busy { range_id, .. } => *range_id == range.range_id,
        RangeCloseOutcome::Closed { range_id, .. } => {
            assert_ne!(*range_id, range.range_id, "{when}: the range closed");
            false
        }
        RangeCloseOutcome::AlreadyNotOpen { range_id, .. } => {
            assert_ne!(*range_id, range.range_id, "{when}: the range is not open");
            false
        }
    });
    assert!(held, "{when}: the pass did not probe the range: {report:?}");
}

/// Takes the limit key lock of the run hook's limit in `gate`'s open
/// transaction.
async fn hold_the_hook_limit_key(gate: &Holder) {
    let _locked = gate
        .query(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_run_limit_lock_key( \
                 (SELECT run_limit_id FROM perennial.perennial_run_limits WHERE name = $2), $3))",
            &[
                &LOCK_NS_LIMIT_KEY,
                &HOOK_LIMIT,
                &whole_limit_key_digest(HOOK_LIMIT),
            ],
        )
        .await;
}

#[tokio::test]
async fn a_range_close_beside_a_run_end_that_starts_its_run_hook_finds_the_range_held_before_during_and_after_it(
) {
    let h = hooked_fixture().await;
    let range = covered_workflow_range(
        &h.pool,
        h.workflow_class_id,
        Utc::now() - ChronoDuration::days(RANGE_AGE_DAYS),
    )
    .await;
    let run = start_in(&h, &range).await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let step = h.claim_and_begin_one_task().await.expect("the step runs");
    h.finish_running_attempt(&step, TaskHandlerOutcome::Completed(b"1".to_vec()), None)
        .await;
    assert_held_open(&h, &range, "before the run end").await;
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    hold_the_hook_limit_key(&gate).await;
    let (ended, ()) = tokio::join!(h.pump_one_wake_up(None), async {
        let _end_waits = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
        assert_held_open(&h, &range, "while the run end holds the run").await;
        gate.rollback().await;
    });
    let (_run, outcome) = ended.expect("the end wake-up");
    assert!(
        matches!(outcome, GraphWakeUpOutcome::Completed { .. }),
        "got {outcome:?}"
    );
    assert_held_open(&h, &range, "after the run end").await;
    let hook_entries = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_attempt_queue q JOIN perennial.perennial_task_runs t ON t.id = q.task_run_id \
         WHERE t.workflow_run_id = $1 AND t.origin = 6 AND q.task_run_id >= $2 AND q.task_run_id < $3",
        &[&run, &range.lower_id, &range.upper_id],
    )
    .await;
    assert_eq!(
        hook_entries, 1,
        "the run hook's entry lives in the run tree's range"
    );
    h.teardown().await;
}
