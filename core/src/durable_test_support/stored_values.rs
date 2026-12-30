//! Helpers of the tests of `workflow_engine::port_tests::stored_values`.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, SealingCodec, TaskExecContext, TaskHandlerOutcome,
    WorkflowSpecConfig,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

pub(crate) const GRAPH: &str = "wf.values";

pub(crate) const APPROVAL: &str = "wf.approval";

pub(crate) const GO: &str = "go";

/// The input that the claim of each task gives to its body, by task name; the
/// text of the refusal when the claim cannot read it.
pub(crate) type ClaimedInputs = Arc<Mutex<BTreeMap<String, Result<String, String>>>>;

/// Notes the claimed input of the attempt `ctx`.
pub(crate) fn note_input(claimed: &ClaimedInputs, ctx: &TaskExecContext) {
    let input = ctx
        .claimed_text(&SealingCodec)
        .map_err(|refused| refused.to_string());
    let _earlier = claimed
        .lock()
        .expect("the claimed inputs")
        .insert(ctx.task_name.clone(), input);
}

pub(crate) fn input_of(claimed: &ClaimedInputs, task: &str) -> Option<Result<String, String>> {
    claimed
        .lock()
        .expect("the claimed inputs")
        .get(task)
        .cloned()
}

/// A harness with the graphs [`GRAPH`] and [`APPROVAL`], each with the signal
/// [`GO`]; the tasks `t.b`, `t.c` and `t.d` note their claimed input and return
/// `null`.
pub(crate) async fn harness() -> (GraphTestHarness, ClaimedInputs) {
    let config = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_signal(GO, 8))
        .with_workflow(WorkflowSpecConfig::graph(APPROVAL).with_signal(GO, 8));
    let mut h = GraphTestHarness::new(config).await;
    let claimed = ClaimedInputs::default();
    for task in ["t.b", "t.c", "t.d"] {
        let noted = Arc::clone(&claimed);
        h.on_task(task, move |ctx: &TaskExecContext| {
            note_input(&noted, ctx);
            TaskHandlerOutcome::ok_json(&Value::Null)
        });
    }
    (h, claimed)
}

/// Every input that `run` and its nodes store, with the column that holds it.
pub(crate) async fn stored_inputs_of(h: &GraphTestHarness, run: Uuid) -> Vec<(String, Vec<u8>)> {
    h.db.client()
        .query(
            "SELECT 'step ' || step_seq, static_input FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 AND static_input IS NOT NULL \
             UNION ALL \
             SELECT 'task run of step ' || step_seq, input FROM perennial.perennial_task_runs \
             WHERE workflow_run_id = $1 \
             UNION ALL \
             SELECT 'run', input FROM perennial.perennial_workflow_runs \
             WHERE id = $1 OR parent_workflow_run_id = $1 \
             ORDER BY 1",
            &[&run],
        )
        .await
        .expect("read the stored inputs")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}
