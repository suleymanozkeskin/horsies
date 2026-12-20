//! Live PostgreSQL tests for graph DAG joins (`AllOf`, `AnyOf`, `QuorumOf`),
//! ended-tolerating edges, task-free join nodes, diamonds, fan-out slicing, and
//! `g.end(output, completes_when)` evaluation.

use serde_json::json;

use crate::broker::workflow_reads::{StepSelector, WorkflowStepReadOutcome, WorkflowStepState};
use crate::catalog::{RunEndKind, WorkflowRunState};
use crate::core::history::reads::DecodedValue;
use crate::workflow_engine::args_merge::NodeInputBinding;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphJoinRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    plain_stored, GraphTestHarness, TaskExecContext, TaskHandlerOutcome,
};

#[tokio::test]
async fn diamond_dag_all_of_completes_with_final_output() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(10)));
    h.on_task("t.b", |ctx| {
        let v = ctx.plain_json()["src"].as_i64().unwrap();
        TaskHandlerOutcome::ok_json(&json!(v + 1))
    });
    h.on_task("t.c", |ctx| {
        let v = ctx.plain_json()["src"].as_i64().unwrap();
        TaskHandlerOutcome::ok_json(&json!(v * 2))
    });
    h.on_task("t.d", |ctx| {
        let j = ctx.plain_json();
        let sum = j["left"].as_i64().unwrap() + j["right"].as_i64().unwrap();
        TaskHandlerOutcome::ok_json(&json!({"sum": sum}))
    });

    h.register_builder("wf.main", 1, |_| {
        let mut b = GraphTaskNodeSpec::new("t.b");
        b.input_bindings.push(NodeInputBinding::NodeValue {
            field: "src".to_owned(),
            source_step_seq: 1,
        });
        let mut c = GraphTaskNodeSpec::new("t.c");
        c.input_bindings.push(NodeInputBinding::NodeValue {
            field: "src".to_owned(),
            source_step_seq: 1,
        });
        let mut d = GraphTaskNodeSpec::new("t.d");
        d.input_bindings.push(NodeInputBinding::NodeValue {
            field: "left".to_owned(),
            source_step_seq: 2,
        });
        d.input_bindings.push(NodeInputBinding::NodeValue {
            field: "right".to_owned(),
            source_step_seq: 3,
        });

        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "b", b, vec![GraphEdge::succeeded(1)]),
                GraphNodeSpec::task(3, "c", c, vec![GraphEdge::succeeded(1)]),
                GraphNodeSpec::task(
                    4,
                    "d",
                    d,
                    vec![GraphEdge::succeeded(2), GraphEdge::succeeded(3)],
                ),
            ],
            end: GraphEndRule::all_of(Some(4), vec![GraphEdge::succeeded(4)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(detail.run.end_kind, Some(RunEndKind::Completed));
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(br#"{"sum":31}"#.to_vec()))
    );
    assert!(detail.failure.is_none());

    h.teardown().await;
}

#[tokio::test]
async fn any_of_join_fires_on_first_success_even_when_sibling_fails() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("fast_win")));
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("USER_ERR", "slow fail")
    });
    h.on_task("t.c", |ctx| {
        let outs = ctx.plain_json()["outs"].clone();
        TaskHandlerOutcome::ok_json(&json!({"saw_outcomes": outs}))
    });

    h.register_builder("wf.main", 1, |_| {
        let mut merge = GraphTaskNodeSpec::new("t.c");
        merge.input_bindings.push(NodeInputBinding::JoinOutcomesOf {
            field: "outs".to_owned(),
            source_step_seqs: vec![1, 2],
        });
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "ok_branch", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "bad_branch", GraphTaskNodeSpec::new("t.fail"), vec![]),
                GraphNodeSpec::task(
                    3,
                    "after_any",
                    merge,
                    vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
                )
                .with_join_rule(GraphJoinRule::AnyOf),
            ],
            end: GraphEndRule::all_of(Some(3), vec![GraphEdge::succeeded(3)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);

    let step_c = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("after_any".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found step after_any, got {other:?}"),
    };
    assert_eq!(step_c.state, WorkflowStepState::Succeeded);

    h.teardown().await;
}

#[tokio::test]
async fn quorum_of_and_task_free_join_node_succeed_at_quorum_and_skip_below_quorum() {
    let mut h = GraphTestHarness::default_harness().await;

    h.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!(1)));
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!(2)));
    h.on_task("t.fail", |_| {
        TaskHandlerOutcome::fail("USER_ERR", "branch 3 failed")
    });
    h.on_task("t.d", |_| {
        TaskHandlerOutcome::ok_json(&json!("quorum_reached"))
    });
    h.on_task("t.e", |_| {
        TaskHandlerOutcome::ok_json(&json!("should_skip"))
    });

    h.register_builder("wf.main", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "w1", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "w2", GraphTaskNodeSpec::new("t.b"), vec![]),
                GraphNodeSpec::task(3, "w3", GraphTaskNodeSpec::new("t.fail"), vec![]),
                // Task-free join node needing 2 of 3 -> succeeds!
                GraphNodeSpec::join(
                    4,
                    "quorum_gate",
                    GraphJoinRule::QuorumOf { min_met: 2 },
                    vec![
                        GraphEdge::succeeded(1),
                        GraphEdge::succeeded(2),
                        GraphEdge::succeeded(3),
                    ],
                ),
                // Downstream of quorum_gate -> runs and succeeds!
                GraphNodeSpec::task(
                    5,
                    "after_quorum",
                    GraphTaskNodeSpec::new("t.d"),
                    vec![GraphEdge::succeeded(4)],
                ),
                // Separate strict AllOf over all 3 -> impossible once w3 fails -> SKIPPED!
                GraphNodeSpec::task(
                    6,
                    "strict_all",
                    GraphTaskNodeSpec::new("t.e"),
                    vec![
                        GraphEdge::succeeded(1),
                        GraphEdge::succeeded(2),
                        GraphEdge::succeeded(3),
                    ],
                ),
            ],
            // End requires after_quorum to succeed and strict_all merely to end (skipped satisfies ended).
            end: GraphEndRule::all_of(Some(5), vec![GraphEdge::succeeded(5), GraphEdge::ended(6)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(br#""quorum_reached""#.to_vec()))
    );

    let gate = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("quorum_gate".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found quorum_gate, got {other:?}"),
    };
    assert_eq!(gate.state, WorkflowStepState::Succeeded);

    let strict = match h
        .read_step(
            run_id,
            &StepSelector::ByNodeId("strict_all".to_owned()),
            None,
        )
        .await
    {
        WorkflowStepReadOutcome::Found(s) => s,
        other => panic!("expected Found strict_all, got {other:?}"),
    };
    assert_eq!(strict.state, WorkflowStepState::Skipped);

    h.teardown().await;
}

#[tokio::test]
async fn fan_out_exceeding_max_starts_per_slice_yields_and_completes_all_nodes() {
    let mut h = GraphTestHarness::default_harness().await;
    h.wake_up_options.max_starts_per_slice = 3;

    h.on_task("t.echo", |ctx: &TaskExecContext| {
        let j = ctx.plain_json();
        TaskHandlerOutcome::ok_json(&json!(j["i"].as_i64().unwrap() * 10))
    });
    h.on_task("t.d", |ctx: &TaskExecContext| {
        let vals = ctx.plain_json()["items"].as_array().unwrap().clone();
        let total: i64 = vals.iter().map(|v| v.as_i64().unwrap()).sum();
        TaskHandlerOutcome::ok_json(&json!(total))
    });

    h.register_builder("wf.main", 1, |_| {
        let mut nodes = Vec::new();
        let mut deps = Vec::new();
        let mut seqs = Vec::new();
        for i in 0..8_i32 {
            let seq = i + 1;
            let mut spec = GraphTaskNodeSpec::new("t.echo");
            spec.static_input = Some(plain_stored(format!(r#"{{"i":{i}}}"#).as_bytes()));
            nodes.push(GraphNodeSpec::task(seq, format!("fan_{i}"), spec, vec![]));
            deps.push(GraphEdge::succeeded(seq));
            seqs.push(seq);
        }
        let mut agg = GraphTaskNodeSpec::new("t.d");
        agg.input_bindings.push(NodeInputBinding::ValuesOf {
            field: "items".to_owned(),
            source_step_seqs: seqs,
        });
        nodes.push(GraphNodeSpec::task(9, "sum", agg, deps));
        Ok(GraphBlueprint {
            nodes,
            end: GraphEndRule::all_of(Some(9), vec![GraphEdge::succeeded(9)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 80).await;
    assert!(
        report.wake_ups_executed >= 3,
        "fan-out of 8 with max_starts_per_slice=3 must yield across multiple wake-up slices"
    );

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    // sum(0..8) * 10 = 28 * 10 = 280
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(b"280".to_vec()))
    );

    h.teardown().await;
}

/// A graph run of nodes whose task attempts stay running until a test ends
/// them, so a test chooses the order in which the steps end. Every task node
/// runs the task `t.a`.
pub(super) struct HeldGraph {
    pub(super) h: GraphTestHarness,
    pub(super) run: uuid::Uuid,
    held: Vec<crate::workflow_engine::port_tests::support::RunningTestAttempt>,
}

impl HeldGraph {
    /// Starts a run of `nodes` and `end`, and lets it run until every task
    /// that it enqueued is held.
    pub(super) async fn start(nodes: Vec<GraphNodeSpec>, end: GraphEndRule) -> Self {
        Self::start_with_children(nodes, end, Vec::new()).await
    }

    /// [`HeldGraph::start`] with child workflows: each of `children` is a
    /// workflow name and its blueprint.
    pub(super) async fn start_with_children(
        nodes: Vec<GraphNodeSpec>,
        end: GraphEndRule,
        children: Vec<(&'static str, GraphBlueprint)>,
    ) -> Self {
        use crate::workflow_engine::port_tests::support::{HarnessConfig, WorkflowSpecConfig};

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
    pub(super) async fn settle(&mut self) {
        let report = self.h.drive_until_quiescent(None, 60).await;
        self.held.extend(report.running_attempts);
    }

    /// The step `node` of the run `run`.
    pub(super) async fn record_in(
        &self,
        run: uuid::Uuid,
        node: &str,
    ) -> crate::broker::workflow_reads::WorkflowStepRecord {
        match self
            .h
            .read_step(run, &StepSelector::ByNodeId(node.to_owned()), None)
            .await
        {
            WorkflowStepReadOutcome::Found(record) => record,
            other => panic!("expected the step {node}, got {other:?}"),
        }
    }

    pub(super) async fn record(
        &self,
        node: &str,
    ) -> crate::broker::workflow_reads::WorkflowStepRecord {
        self.record_in(self.run, node).await
    }

    pub(super) async fn state(&self, node: &str) -> WorkflowStepState {
        self.record(node).await.state
    }

    /// The child run that the step `node` of the run started.
    pub(super) async fn child_of(&self, node: &str) -> uuid::Uuid {
        self.record(node)
            .await
            .child_workflow_run_id
            .unwrap_or_else(|| panic!("the step {node} started no child run"))
    }

    /// Takes the held attempt of the step `node` of `run` out of the held
    /// attempts.
    async fn take_held(
        &mut self,
        run: uuid::Uuid,
        node: &str,
    ) -> crate::workflow_engine::port_tests::support::RunningTestAttempt {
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
    pub(super) async fn end_in(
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
    pub(super) async fn end(&mut self, node: &str, outcome: TaskHandlerOutcome) {
        self.end_in(self.run, node, outcome).await;
    }

    pub(super) async fn succeed(&mut self, node: &str) {
        self.end(node, TaskHandlerOutcome::ok_json(&json!(1))).await;
    }

    pub(super) async fn fail(&mut self, node: &str) {
        self.fail_with(node, "USER_ERR").await;
    }

    pub(super) async fn fail_with(&mut self, node: &str, code: &str) {
        self.end(node, TaskHandlerOutcome::fail(code, "failed"))
            .await;
    }

    /// Ends the held task of `node` with `outcome` and does not let the run go
    /// on.
    pub(super) async fn end_only(&mut self, node: &str, outcome: TaskHandlerOutcome) {
        let attempt = self.take_held(self.run, node).await;
        self.h.finish_running_attempt(&attempt, outcome, None).await;
    }

    /// Claims, begins and executes the next wake-up, and answers its result.
    pub(super) async fn try_next_wake_up(
        &self,
    ) -> Result<crate::workflow_engine::steps::GraphWakeUpOutcome, crate::broker::error::BrokerError>
    {
        use crate::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
        use crate::broker::core_rows::StatementLog;
        use crate::workflow_engine::steps::execute_graph_wake_up;
        use crate::workflow_engine::wake_up::{
            begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
        };

        let claimed = claim_wake_ups(
            &self.h.pool,
            StatementLog::Off,
            &ClaimWakeUpsRequest {
                worker_id: self.h.ids.worker_id,
                routes: self.h.all_wake_up_routes(),
                limit: crate::broker::claims::ClaimLimit::from_constant(1),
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
    pub(super) async fn lose(&mut self, node: &str) {
        use crate::broker::core_rows::StatementLog;
        use crate::broker::terminalization::{end_task_run_batch, EndBatchOptions, EndTaskRunItem};
        use crate::core::lifecycle::attempt::AttemptFence;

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

    /// The worker of the held attempt of `node` dies and a reaper pass settles its begun attempt, as the reaper of a
    /// live worker does (`TaskEndDeadWorkerReleaser`): the attempt is lost with its worker, no retry. Gives the
    /// report of the pass.
    pub(super) async fn lose_by_reaper(
        &mut self,
        node: &str,
    ) -> crate::worker::recovery::ReapWorkersReport {
        use crate::broker::core_rows::StatementLog;
        use crate::worker::recovery::{
            reap_unreaped_workers, ReapWorkersOptions, TaskEndDeadWorkerReleaser,
        };

        let _held = self.take_held(self.run, node).await;
        let client = crate::test_support::connect(self.h.db.url()).await;
        let marked = client
            .execute(
                "UPDATE horsies.horsies_workers \
                 SET dead_at = greatest(horsies.horsies_now(), alive_at) WHERE worker_id = $1",
                &[&self.h.ids.worker_id],
            )
            .await
            .expect("mark the worker dead");
        assert_eq!(marked, 1, "one worker row");
        let report = reap_unreaped_workers(
            &self.h.pool,
            StatementLog::Off,
            ReapWorkersOptions {
                max_workers_per_pass: 16,
                max_entries_per_step: 64,
            },
            Some(&TaskEndDeadWorkerReleaser::new(
                crate::broker::pools::open_pools_with_held_pump_for_test_url(self.h.db.url()),
            )),
        )
        .await
        .expect("the reaper pass");
        // The harness drives its wake-ups with the one worker id of its registration: the row lives again, as the
        // worker that serves the run after the reaper pass.
        let revived = client
            .execute(
                "UPDATE horsies.horsies_workers SET dead_at = NULL, reaped_at = NULL WHERE worker_id = $1",
                &[&self.h.ids.worker_id],
            )
            .await
            .expect("the worker lives again");
        assert_eq!(revived, 1, "one worker row");
        self.settle().await;
        report
    }

    pub(super) async fn finish(self) {
        self.h.teardown().await;
    }
}

fn held_task(step_seq: i32, node_id: &str, dependencies: Vec<GraphEdge>) -> GraphNodeSpec {
    GraphNodeSpec::task(
        step_seq,
        node_id,
        GraphTaskNodeSpec::new("t.a"),
        dependencies,
    )
}

/// The edges that succeed from `from`.
fn after_success_of(from: &[i32]) -> Vec<GraphEdge> {
    from.iter().copied().map(GraphEdge::succeeded).collect()
}

/// Three roots `r0..r2` and a join node `gate` over them with `rule`.
async fn roots_and_gate(rule: GraphJoinRule) -> HeldGraph {
    HeldGraph::start(
        vec![
            held_task(1, "r0", vec![]),
            held_task(2, "r1", vec![]),
            held_task(3, "r2", vec![]),
            held_task(4, "gate", after_success_of(&[1, 2, 3])).with_join_rule(rule),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(4)]),
    )
    .await
}

/// An all-of node waits for every parent, whichever parent ends last.
#[tokio::test]
async fn an_all_of_node_runs_when_its_parents_end_in_reverse_order() {
    let mut graph = roots_and_gate(GraphJoinRule::AllOf).await;
    assert_eq!(graph.state("gate").await, WorkflowStepState::Pending);

    graph.succeed("r2").await;
    graph.succeed("r1").await;
    assert_eq!(graph.state("gate").await, WorkflowStepState::Pending);
    graph.succeed("r0").await;

    assert_eq!(graph.state("gate").await, WorkflowStepState::Started);
    graph.finish().await;
}

/// An any-of node starts when the last parent in its list is the first to
/// succeed.
#[tokio::test]
async fn an_any_of_node_starts_when_the_last_listed_parent_succeeds_first() {
    let mut graph = roots_and_gate(GraphJoinRule::AnyOf).await;

    graph.succeed("r2").await;

    assert_eq!(graph.state("gate").await, WorkflowStepState::Started);
    graph.finish().await;
}

/// An any-of node waits while a success is still possible, counts no failed
/// parent, and starts at the first success.
#[tokio::test]
async fn an_any_of_node_waits_while_a_success_is_possible_and_starts_on_it() {
    let mut graph = HeldGraph::start(
        vec![
            held_task(1, "r0", vec![]),
            held_task(2, "r1", vec![]),
            held_task(3, "gate", after_success_of(&[1, 2])).with_join_rule(GraphJoinRule::AnyOf),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(3)]),
    )
    .await;

    graph.fail("r0").await;
    assert_eq!(graph.state("gate").await, WorkflowStepState::Pending);
    graph.succeed("r1").await;

    assert_eq!(graph.state("gate").await, WorkflowStepState::Started);
    graph.finish().await;
}

/// An any-of node over one parent follows it: it starts when the parent
/// succeeds and is skipped when the parent fails.
#[tokio::test]
async fn an_any_of_node_over_one_parent_follows_it() {
    let nodes = || {
        vec![
            held_task(1, "r0", vec![]),
            held_task(2, "gate", after_success_of(&[1])).with_join_rule(GraphJoinRule::AnyOf),
        ]
    };
    let end = || GraphEndRule::all_of(None, vec![GraphEdge::ended(2)]);
    let mut succeeded = HeldGraph::start(nodes(), end()).await;
    let mut failed = HeldGraph::start(nodes(), end()).await;

    succeeded.succeed("r0").await;
    failed.fail("r0").await;

    assert_eq!(succeeded.state("gate").await, WorkflowStepState::Started);
    assert_eq!(failed.state("gate").await, WorkflowStepState::Skipped);
    succeeded.finish().await;
    failed.finish().await;
}

/// A skipped any-of node skips the all-of node that waits for it.
#[tokio::test]
async fn a_skipped_any_of_node_skips_its_all_of_dependent() {
    let mut graph = HeldGraph::start(
        vec![
            held_task(1, "r0", vec![]),
            held_task(2, "any", after_success_of(&[1])).with_join_rule(GraphJoinRule::AnyOf),
            held_task(3, "after", after_success_of(&[2])),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(3)]),
    )
    .await;

    graph.fail("r0").await;

    assert_eq!(graph.state("any").await, WorkflowStepState::Skipped);
    assert_eq!(graph.state("after").await, WorkflowStepState::Skipped);
    graph.finish().await;
}

/// A second parent that ends leaves a started any-of node as it is: one
/// task run, the one of the first success.
#[tokio::test]
async fn another_parent_ending_leaves_a_started_any_of_node_untouched() {
    let mut graph = HeldGraph::start(
        vec![
            held_task(1, "r0", vec![]),
            held_task(2, "r1", vec![]),
            held_task(3, "gate", after_success_of(&[1, 2])).with_join_rule(GraphJoinRule::AnyOf),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(3)]),
    )
    .await;
    graph.succeed("r0").await;
    let first = graph.record("gate").await;

    graph.succeed("r1").await;

    let second = graph.record("gate").await;
    assert_eq!(second.state, WorkflowStepState::Started);
    assert_eq!(second.task_run_id, first.task_run_id);
    assert!(first.task_run_id.is_some());
    graph.finish().await;
}

/// A quorum of every parent needs every success; a quorum of one starts at
/// the first.
#[tokio::test]
async fn a_quorum_of_every_parent_needs_all_and_a_quorum_of_one_needs_one() {
    let mut all = roots_and_gate(GraphJoinRule::QuorumOf { min_met: 3 }).await;
    all.succeed("r0").await;
    all.succeed("r1").await;
    assert_eq!(all.state("gate").await, WorkflowStepState::Pending);
    all.succeed("r2").await;
    assert_eq!(all.state("gate").await, WorkflowStepState::Started);
    all.finish().await;

    let mut one = roots_and_gate(GraphJoinRule::QuorumOf { min_met: 1 }).await;
    one.succeed("r0").await;
    assert_eq!(one.state("gate").await, WorkflowStepState::Started);
    one.finish().await;
}

/// A quorum that can no longer be met is skipped, and so is the all-of node
/// that waits for it.
#[tokio::test]
async fn an_unreachable_quorum_skips_itself_and_its_all_of_dependent() {
    let mut graph = HeldGraph::start(
        vec![
            held_task(1, "r0", vec![]),
            held_task(2, "r1", vec![]),
            held_task(3, "r2", vec![]),
            held_task(4, "gate", after_success_of(&[1, 2, 3]))
                .with_join_rule(GraphJoinRule::QuorumOf { min_met: 2 }),
            held_task(5, "after", after_success_of(&[4])),
        ],
        GraphEndRule::all_of(None, vec![GraphEdge::ended(5), GraphEdge::ended(3)]),
    )
    .await;

    graph.fail("r0").await;
    assert_eq!(graph.state("gate").await, WorkflowStepState::Pending);
    graph.fail("r1").await;

    assert_eq!(graph.state("gate").await, WorkflowStepState::Skipped);
    assert_eq!(graph.state("after").await, WorkflowStepState::Skipped);
    graph.finish().await;
}
