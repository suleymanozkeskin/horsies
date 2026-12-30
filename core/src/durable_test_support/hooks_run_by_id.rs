//! Helpers of the tests of `workflow_engine::hooks::run_by_id_tests`.

use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use crate::durable_test_support::hooks::harness;
use uuid::Uuid;

/// The harness of the hook tests: see [`harness`].
pub(crate) async fn hooked_harness() -> GraphTestHarness {
    harness().await
}

/// The step task run and the hook task run of one run of `wf.with_hooks`.
pub(crate) struct EndedRuns {
    pub(crate) step: Uuid,
    pub(crate) hook: Uuid,
}

pub(crate) fn failure() -> TaskHandlerOutcome {
    TaskHandlerOutcome::fail("BOOM", "it broke")
}

/// Runs `wf.with_hooks` to its end. Its one step ends as `step`, and its hook
/// task run fails.
pub(crate) async fn ended_runs(h: &GraphTestHarness, step: TaskHandlerOutcome) -> EndedRuns {
    let _run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let step_run = h.claim_and_begin_one_task().await.expect("the step run");
    h.finish_running_attempt(&step_run, step, None).await;
    let _ended = h.pump_one_wake_up(None).await.expect("end wake-up");
    let hook_run = h.claim_and_begin_one_task().await.expect("the hook run");
    assert_eq!(hook_run.claimed.origin, 6, "a run hook");
    h.finish_running_attempt(&hook_run, failure(), None).await;
    EndedRuns {
        step: step_run.claimed.task_run_id,
        hook: hook_run.claimed.task_run_id,
    }
}

/// The failed hook task run of a run of `wf.with_hooks`.
pub(crate) async fn failed_hook_run(h: &GraphTestHarness) -> Uuid {
    let completed = TaskHandlerOutcome::Completed(b"7".to_vec());
    ended_runs(h, completed).await.hook
}
