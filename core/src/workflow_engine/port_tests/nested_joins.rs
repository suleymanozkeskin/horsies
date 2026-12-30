//! Live PostgreSQL tests for nested join trees (`AllOf`, `AnyOf`, `QuorumOf`
//! nesting `.join()` members) in graph workflow wake-ups: nested readiness,
//! task-free `Join` nodes with nested trees, quorum boundary cases, skipped
//! members (plain vs `.ended()`), early skip while sibling leaves still run,
//! and early workflow failure with exact `EndJoinNotMet` reporting.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;

use crate::broker::workflow_reads::{
    StepSelector, WorkflowRunFailureCause, WorkflowStepReadOutcome, WorkflowStepState,
};
use crate::history::reads::DecodedValue;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::join_tree::{GraphJoinMember, GraphJoinTree};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, TaskHandlerOutcome};
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};

fn root_task(seq: i32, id: &str, task_name: &str) -> GraphNodeSpec {
    GraphNodeSpec::task(seq, id, GraphTaskNodeSpec::new(task_name), vec![])
}

async fn step_state(h: &GraphTestHarness, run_id: uuid::Uuid, seq: i32) -> WorkflowStepState {
    match h.read_step(run_id, &StepSelector::BySeq(seq), None).await {
        WorkflowStepReadOutcome::Found(step) => step.state,
        other @ (WorkflowStepReadOutcome::StepNotRecordedYet
        | WorkflowStepReadOutcome::StepNotInGraph
        | WorkflowStepReadOutcome::NodeIdOnDurableFunctionRun
        | WorkflowStepReadOutcome::GraphNotBuiltYet
        | WorkflowStepReadOutcome::Absent(_)) => panic!("expected step {seq}, got {other:?}"),
    }
}

#[tokio::test]
async fn nested_all_of_inside_any_of_and_quorum_of_complete_through_live_graph_slices() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.a", |_| TaskHandlerOutcome::fail("BOOM", "a failed"));
    h.on_task("t.b", |_| TaskHandlerOutcome::ok_json(&json!("b")));
    h.on_task("t.c", |_| TaskHandlerOutcome::ok_json(&json!("c")));
    h.on_task("t.d", |_| TaskHandlerOutcome::ok_json(&json!("d")));
    h.on_task("t.e", |_| TaskHandlerOutcome::ok_json(&json!("merged")));

    h.register_builder("wf.main", 1, |_| {
        // m waits for AnyOf(AllOf(a, b), AllOf(c, d))
        let m_waits = GraphJoinTree::any_of_members(vec![
            GraphJoinMember::join(GraphJoinTree::all_of(vec![
                GraphEdge::succeeded(1),
                GraphEdge::succeeded(2),
            ])),
            GraphJoinMember::join(GraphJoinTree::all_of(vec![
                GraphEdge::succeeded(3),
                GraphEdge::succeeded(4),
            ])),
        ]);
        // Join node j waits for QuorumOf(2, AnyOf(a, c), AllOf(b, d), m)
        let j_waits = GraphJoinTree::quorum_of_members(
            2,
            vec![
                GraphJoinMember::join(GraphJoinTree::any_of(vec![
                    GraphEdge::succeeded(1),
                    GraphEdge::succeeded(3),
                ])),
                GraphJoinMember::join(GraphJoinTree::all_of(vec![
                    GraphEdge::succeeded(2),
                    GraphEdge::succeeded(4),
                ])),
                GraphJoinMember::succeeded(5),
            ],
        );
        Ok(GraphBlueprint {
            nodes: vec![
                root_task(1, "a", "t.a"),
                root_task(2, "b", "t.b"),
                root_task(3, "c", "t.c"),
                root_task(4, "d", "t.d"),
                GraphNodeSpec::task(5, "m", GraphTaskNodeSpec::new("t.e"), vec![])
                    .with_waits_for(m_waits),
                GraphNodeSpec::join_tree(6, "j", j_waits),
            ],
            end: GraphEndRule::new(
                Some(5),
                GraphJoinTree::all_of_members(vec![
                    GraphJoinMember::succeeded(5),
                    GraphJoinMember::succeeded(6),
                ]),
            ),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(detail.run.end_kind, Some(RunEndKind::Completed));
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(br#""merged""#.to_vec()))
    );
    assert_eq!(
        step_state(&h, run_id, 5).await,
        WorkflowStepState::Succeeded
    );
    assert_eq!(
        step_state(&h, run_id, 6).await,
        WorkflowStepState::Succeeded
    );
    h.teardown().await;
}

#[tokio::test]
async fn failed_member_in_nested_join_triggers_early_skip_while_sibling_leaves_run() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("BOOM", "failed"));
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.on_task("t.echo", |_| TaskHandlerOutcome::ok_json(&json!("ok")));

    // target waits for AnyOf(AllOf(a, b), AllOf(c, d)): a and c fail while b and d stay running;
    // target must skip immediately even though b and d have not ended.
    h.register_builder("wf.main", 1, |_| {
        let target_waits = GraphJoinTree::any_of_members(vec![
            GraphJoinMember::join(GraphJoinTree::all_of(vec![
                GraphEdge::succeeded(1),
                GraphEdge::succeeded(2),
            ])),
            GraphJoinMember::join(GraphJoinTree::all_of(vec![
                GraphEdge::succeeded(3),
                GraphEdge::succeeded(4),
            ])),
        ]);
        Ok(GraphBlueprint {
            nodes: vec![
                root_task(1, "a", "t.fail"),
                root_task(2, "b", "t.slow"),
                root_task(3, "c", "t.fail"),
                root_task(4, "d", "t.slow"),
                GraphNodeSpec::task(5, "target", GraphTaskNodeSpec::new("t.echo"), vec![])
                    .with_waits_for(target_waits),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(5)]),
        })
    });

    let skip_run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let report = h.drive_until_quiescent(None, 20).await;
    assert_eq!(report.running_attempts.len(), 2, "b and d stay running");
    assert_eq!(
        step_state(&h, skip_run, 5).await,
        WorkflowStepState::Skipped
    );
    h.teardown().await;
}

#[tokio::test]
async fn failed_member_in_nested_end_join_reports_only_unsatisfied_branch_leaves() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("BOOM", "failed"));
    h.on_task("t.echo", |_| TaskHandlerOutcome::ok_json(&json!("ok")));

    // Nested completes_when = AllOf(AnyOf(a, b), c): a succeeds, b fails, c fails.
    // AnyOf(a, b) is Met, so EndJoinNotMet blames ONLY "c" (not "b").
    h.register_builder("wf.child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                root_task(1, "a", "t.echo"),
                root_task(2, "b", "t.fail"),
                root_task(3, "c", "t.fail"),
            ],
            end: GraphEndRule::new(
                None,
                GraphJoinTree::all_of_members(vec![
                    GraphJoinMember::join(GraphJoinTree::any_of(vec![
                        GraphEdge::succeeded(1),
                        GraphEdge::succeeded(2),
                    ])),
                    GraphJoinMember::succeeded(3),
                ]),
            ),
        })
    });

    let fail_run = h.start_graph("wf.child", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 30).await;
    let detail = h.read_run(fail_run, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Failed);
    match detail.failure.as_ref().map(|f| &f.cause) {
        Some(WorkflowRunFailureCause::EndJoinNotMet {
            not_completed,
            total,
        }) => {
            assert_eq!(not_completed, &vec!["c".to_owned()]);
            assert_eq!(*total, 1);
        }
        other @ (None
        | Some(
            WorkflowRunFailureCause::Declared(_)
            | WorkflowRunFailureCause::BuiltIn(_)
            | WorkflowRunFailureCause::FailedByOperator
            | WorkflowRunFailureCause::FailedByRun
            | WorkflowRunFailureCause::EndJoinNotMetErased(_),
        )) => panic!("expected EndJoinNotMet naming only c, got {other:?}"),
    }
    h.teardown().await;
}

#[tokio::test]
async fn skipped_member_inside_nested_join_propagates_skip_on_plain_edge_and_satisfies_ended_edge()
{
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("BOOM", "failed"));
    h.on_task("t.echo", |_| TaskHandlerOutcome::ok_json(&json!("ok")));

    h.register_builder("wf.main", 1, |_| {
        // 1: a (fails) -> 2: b (waits_for a -> Skipped)
        // 3: c (succeeds), 4: d (fails)
        // 5: plain_consumer waits_for AllOf(AnyOf(b, d), c) -> Skipped (b skipped, d failed)
        // 6: ended_consumer waits_for AllOf(AnyOf(b.ended(), d), c) -> Succeeded (b.ended() holds!)
        let plain_waits = GraphJoinTree::all_of_members(vec![
            GraphJoinMember::join(GraphJoinTree::any_of(vec![
                GraphEdge::succeeded(2),
                GraphEdge::succeeded(4),
            ])),
            GraphJoinMember::succeeded(3),
        ]);
        let ended_waits = GraphJoinTree::all_of_members(vec![
            GraphJoinMember::join(GraphJoinTree::any_of(vec![
                GraphEdge::ended(2),
                GraphEdge::succeeded(4),
            ])),
            GraphJoinMember::succeeded(3),
        ]);
        Ok(GraphBlueprint {
            nodes: vec![
                root_task(1, "a", "t.fail"),
                GraphNodeSpec::task(
                    2,
                    "b",
                    GraphTaskNodeSpec::new("t.echo"),
                    vec![GraphEdge::succeeded(1)],
                ),
                root_task(3, "c", "t.echo"),
                root_task(4, "d", "t.fail"),
                GraphNodeSpec::task(
                    5,
                    "plain_consumer",
                    GraphTaskNodeSpec::new("t.echo"),
                    vec![],
                )
                .with_waits_for(plain_waits),
                GraphNodeSpec::task(
                    6,
                    "ended_consumer",
                    GraphTaskNodeSpec::new("t.echo"),
                    vec![],
                )
                .with_waits_for(ended_waits),
            ],
            end: GraphEndRule::all_of(Some(6), vec![GraphEdge::ended(5), GraphEdge::succeeded(6)]),
        })
    });

    let run_id = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;

    let detail = h.read_run(run_id, None).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(step_state(&h, run_id, 2).await, WorkflowStepState::Skipped);
    assert_eq!(step_state(&h, run_id, 5).await, WorkflowStepState::Skipped);
    assert_eq!(
        step_state(&h, run_id, 6).await,
        WorkflowStepState::Succeeded
    );
    h.teardown().await;
}

#[tokio::test]
async fn nested_quorum_over_mixed_sub_joins_resolves_at_exact_boundary_and_skips_below() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task("t.echo", |_| TaskHandlerOutcome::ok_json(&json!("ok")));
    h.on_task("t.fail", |_| TaskHandlerOutcome::fail("BOOM", "failed"));

    // QuorumOf(2, AllOf(a, b), AnyOf(c, d), e):
    // wf.main: a=ok, b=fail (AllOf=Imp), c=fail, d=ok (AnyOf=Met), e=ok (Met) -> 2/3 Met -> runs!
    let make_quorum_blueprint = |d_task: &'static str| {
        let waits = GraphJoinTree::quorum_of_members(
            2,
            vec![
                GraphJoinMember::join(GraphJoinTree::all_of(vec![
                    GraphEdge::succeeded(1),
                    GraphEdge::succeeded(2),
                ])),
                GraphJoinMember::join(GraphJoinTree::any_of(vec![
                    GraphEdge::succeeded(3),
                    GraphEdge::succeeded(4),
                ])),
                GraphJoinMember::succeeded(5),
            ],
        );
        GraphBlueprint {
            nodes: vec![
                root_task(1, "a", "t.echo"),
                root_task(2, "b", "t.fail"),
                root_task(3, "c", "t.fail"),
                root_task(4, "d", d_task),
                root_task(5, "e", "t.echo"),
                GraphNodeSpec::task(6, "after_quorum", GraphTaskNodeSpec::new("t.echo"), vec![])
                    .with_waits_for(waits),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(6)]),
        }
    };

    h.register_builder("wf.main", 1, move |_| Ok(make_quorum_blueprint("t.echo")));
    h.register_builder("wf.child", 1, move |_| Ok(make_quorum_blueprint("t.fail")));

    let met_run = h.start_graph("wf.main", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;
    assert_eq!(
        step_state(&h, met_run, 6).await,
        WorkflowStepState::Succeeded
    );

    let below_run = h.start_graph("wf.child", 1, br#"{}"#).await;
    let _ = h.drive_until_quiescent(None, 50).await;
    assert_eq!(
        step_state(&h, below_run, 6).await,
        WorkflowStepState::Skipped
    );
    h.teardown().await;
}
