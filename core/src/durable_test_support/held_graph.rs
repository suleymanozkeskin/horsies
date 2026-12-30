//! Helpers of the tests of `workflow_engine::port_tests::joins_and_patterns`.

use crate::durable_test_support::graph_harness::{GraphTestHarness, TaskHandlerOutcome};
use perennial_core_store::broker::workflow_reads::{
    StepSelector, WorkflowStepReadOutcome, WorkflowStepState,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEndRule, GraphNodeSpec,
};
use serde_json::json;

/// A graph run of nodes whose task attempts stay running until a test ends
/// them, so a test chooses the order in which the steps end. Every task node
/// runs the task `t.a`.
pub(crate) struct HeldGraph {
    pub(crate) h: GraphTestHarness,
    pub(crate) run: uuid::Uuid,
    held: Vec<crate::durable_test_support::graph_harness::RunningTestAttempt>,
}

impl HeldGraph {
    /// Starts a run of `nodes` and `end`, and lets it run until every task
    /// that it enqueued is held.
    pub(crate) async fn start(nodes: Vec<GraphNodeSpec>, end: GraphEndRule) -> Self {
        Self::start_with_children(nodes, end, Vec::new()).await
    }

    /// [`HeldGraph::start`] with child workflows: each of `children` is a
    /// workflow name and its blueprint.
    pub(crate) async fn start_with_children(
        nodes: Vec<GraphNodeSpec>,
        end: GraphEndRule,
        children: Vec<(&'static str, GraphBlueprint)>,
    ) -> Self {
        use crate::durable_test_support::graph_harness::{HarnessConfig, WorkflowSpecConfig};

        let mut config = HarnessConfig::default();
        for (name, _) in &children {
            config = config.with_workflow(WorkflowSpecConfig::graph(*name));
        }
        let mut h = GraphTestHarness::new(config).await;
        h.on_task("t.a", |_| TaskHandlerOutcome::LeaveRunning);
        for (name, blueprint) in children {
            h.register_builder(name, 1, move |_| Ok(blueprint.clone()));
        }
        let blueprint = GraphBlueprint { nodes, end };
        h.register_builder("wf.main", 1, move |_| Ok(blueprint.clone()));
        let run = h.start_graph("wf.main", 1, br#"{}"#).await;
        let mut graph = Self {
            h,
            run,
            held: Vec::new(),
        };
        graph.settle().await;
        graph
    }

    /// Runs wake-ups and claims tasks until nothing is ready; the tasks of
    /// `t.a` stay held.
    pub(crate) async fn settle(&mut self) {
        let report = self.h.drive_until_quiescent(None, 60).await;
        self.held.extend(report.running_attempts);
    }

    /// The step `node` of the run `run`.
    pub(crate) async fn record_in(
        &self,
        run: uuid::Uuid,
        node: &str,
    ) -> perennial_core_store::broker::workflow_reads::WorkflowStepRecord {
        match self
            .h
            .read_step(run, &StepSelector::ByNodeId(node.to_owned()), None)
            .await
        {
            WorkflowStepReadOutcome::Found(record) => record,
            other => panic!("expected the step {node}, got {other:?}"),
        }
    }

    pub(crate) async fn record(
        &self,
        node: &str,
    ) -> perennial_core_store::broker::workflow_reads::WorkflowStepRecord {
        self.record_in(self.run, node).await
    }

    pub(crate) async fn state(&self, node: &str) -> WorkflowStepState {
        self.record(node).await.state
    }

    /// The child run that the step `node` of the run started.
    pub(crate) async fn child_of(&self, node: &str) -> uuid::Uuid {
        self.record(node)
            .await
            .child_workflow_run_id
            .unwrap_or_else(|| panic!("the step {node} started no child run"))
    }

    /// Takes the held attempt of the step `node` of `run` out of the held
    /// attempts.
    pub(crate) async fn take_held(
        &mut self,
        run: uuid::Uuid,
        node: &str,
    ) -> crate::durable_test_support::graph_harness::RunningTestAttempt {
        let task = self
            .record_in(run, node)
            .await
            .task_run_id
            .unwrap_or_else(|| panic!("the step {node} has no task run"));
        let position = self
            .held
            .iter()
            .position(|attempt| attempt.claimed.task_run_id == task)
            .unwrap_or_else(|| panic!("the task of {node} is not held"));
        self.held.remove(position)
    }

    /// Ends the held task of `node` of `run` with `outcome`, then lets the
    /// runs go on.
    pub(crate) async fn end_in(
        &mut self,
        run: uuid::Uuid,
        node: &str,
        outcome: TaskHandlerOutcome,
    ) {
        let attempt = self.take_held(run, node).await;
        self.h.finish_running_attempt(&attempt, outcome, None).await;
        self.settle().await;
    }

    /// Ends the held task of `node` with `outcome`, then lets the run go on.
    pub(crate) async fn end(&mut self, node: &str, outcome: TaskHandlerOutcome) {
        self.end_in(self.run, node, outcome).await;
    }

    pub(crate) async fn succeed(&mut self, node: &str) {
        self.end(node, TaskHandlerOutcome::ok_json(&json!(1))).await;
    }

    pub(crate) async fn fail(&mut self, node: &str) {
        self.fail_with(node, "USER_ERR").await;
    }

    pub(crate) async fn fail_with(&mut self, node: &str, code: &str) {
        self.end(node, TaskHandlerOutcome::fail(code, "failed"))
            .await;
    }

    /// Ends the held task of `node` with `outcome` and does not let the run go
    /// on.
    pub(crate) async fn end_only(&mut self, node: &str, outcome: TaskHandlerOutcome) {
        let attempt = self.take_held(self.run, node).await;
        self.h.finish_running_attempt(&attempt, outcome, None).await;
    }

    /// Claims, begins and executes the next wake-up, and answers its result.
    pub(crate) async fn try_next_wake_up(
        &self,
    ) -> Result<
        crate::durable::graph_steps::GraphWakeUpOutcome,
        perennial_core_store::broker::error::BrokerError,
    > {
        use crate::durable::graph_steps::execute_graph_wake_up;
        use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
        use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
        use perennial_core_store::broker::core_rows::StatementLog;

        let claimed = claim_wake_ups(
            &self.h.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: self.h.ids.worker_id,
                routes: self.h.all_wake_up_routes(),
                limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
                runs_held_by_worker: Vec::new(),
            },
        )
        .await
        .expect("claim_wake_ups");
        let entry = claimed.claimed.into_iter().next().expect("a due wake-up");
        let begun = match begin_wake_up(
            &self.h.pool,
            StatementLog::Off,
            &BeginWakeUpRequest {
                workflow_run_id: entry.workflow_run_id,
                retention_class_id: entry.retention_class_id,
                worker_id: self.h.ids.worker_id,
                claim_generation: entry.claim_generation,
                served_version_ids: None,
                crash_limit: None,
            },
        )
        .await
        .expect("begin_wake_up")
        {
            BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
            other => panic!("unexpected begin_wake_up outcome: {other:?}"),
        };
        Box::pin(execute_graph_wake_up(
            &self.h.pool,
            StatementLog::Off,
            None,
            &begun,
            &self.h.builders,
            self.h.wake_up_options.clone(),
            None,
        ))
        .await
    }

    /// Ends the held attempt of `node` as recovery ends the attempt of a
    /// worker that died: lost with its worker, no retry.
    pub(crate) async fn lose(&mut self, node: &str) {
        use perennial_core_model::core::lifecycle::attempt::AttemptFence;
        use perennial_core_store::broker::core_rows::StatementLog;
        use perennial_core_store::broker::terminalization::{
            end_task_run_batch, EndBatchOptions, EndTaskRunItem,
        };

        let attempt = self.take_held(self.run, node).await;
        let fence = AttemptFence {
            task_run_id: attempt.claimed.task_run_id,
            claim_generation: attempt.claimed.claim_generation,
            worker_id: self.h.ids.worker_id,
            attempt: attempt.claimed.attempt,
        };
        let item =
            EndTaskRunItem::recovery_worker_lost(fence, attempt.claimed.retention_class_id, None);
        end_task_run_batch(
            &self.h.pool,
            StatementLog::Off,
            None,
            &[item],
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("the recovery end of the lost attempt");
        self.settle().await;
    }

    pub(crate) async fn finish(self) {
        self.h.teardown().await;
    }
}
