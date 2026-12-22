//! The graph engine takes no fact that its rows do not hold: a child step's
//! policy at its parent's end comes from its shape node, and an unbuilt child
//! that a parent's cancel ends takes the parent's task policy. (The run limit
//! keys of graph steps: `limit_keys_tests.rs`.)

use std::collections::BTreeMap;

use chrono::DateTime;
use uuid::Uuid;

use super::*;
use crate::workflow_engine::graph_runtime::{
    GraphChildNodeSpec, GraphEndRule, GraphNodeKind, GraphTaskNodeSpec, ShapeNodeMeta,
};

fn owner() -> Uuid {
    Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0099)
}

fn contract_text(error: BrokerError) -> String {
    match error {
        BrokerError::HistoryReadContract(text) => text,
        other => panic!("expected a read contract error, got {other}"),
    }
}

fn shape_with(kind: GraphNodeKind) -> DecodedGraphShape {
    DecodedGraphShape {
        shape_id: 1,
        shape_digest: Uuid::nil(),
        created_at: DateTime::from_timestamp_micros(0).expect("time"),
        nodes: vec![ShapeNodeMeta {
            step_seq: 1,
            node_id: "node".to_owned(),
            kind,
            waits_for: None,
            hook_target_ids: Vec::new(),
        }],
        outgoing_edges: BTreeMap::new(),
        policy: GraphEndRule::all_of(None, Vec::new()),
    }
}

#[test]
fn a_child_step_takes_the_policy_of_its_shape_node() {
    for policy in [ChildAtParentEnd::Cancel, ChildAtParentEnd::KeepRunning] {
        let mut spec = GraphChildNodeSpec::new("wf.child");
        spec.when_parent_ends = policy;
        let shape = shape_with(GraphNodeKind::ChildWorkflow(spec));
        assert_eq!(
            child_at_parent_end_of(&shape, owner(), 1).expect("a policy"),
            policy
        );
    }
}

/// The engine once cancelled such a child at its parent's end.
#[test]
fn a_child_step_without_a_child_node_is_a_defect_not_a_cancel() {
    let task_node = shape_with(GraphNodeKind::Task(GraphTaskNodeSpec::new("t.a")));
    let text =
        contract_text(child_at_parent_end_of(&task_node, owner(), 1).expect_err("a task node"));
    assert!(text.contains("child step 1"), "{text}");
    let missing =
        contract_text(child_at_parent_end_of(&task_node, owner(), 2).expect_err("no node"));
    assert!(missing.contains("child step 2"), "{missing}");
}

fn inbox(seq: i64, kind: i16, command: Option<i16>, policy: Option<i16>) -> InboxRow {
    InboxRow {
        seq,
        kind,
        step_seq: None,
        outcome_kind: None,
        signal_seq: None,
        command,
        ending_task_policy: policy,
    }
}

#[test]
fn the_cascade_cancel_policy_is_the_widest_of_the_cancels_and_none_without_one() {
    let waiting = EndingTaskPolicy::WaitingOrClaimedOnly.to_db_code();
    let running = EndingTaskPolicy::IncludeRunning.to_db_code();
    assert_eq!(
        widest_cascade_cancel_policy(owner(), &[inbox(1, 4, Some(1), None)]).expect("no cancel"),
        None
    );
    assert_eq!(
        widest_cascade_cancel_policy(owner(), &[inbox(1, 4, Some(3), Some(waiting))])
            .expect("one cancel"),
        Some(EndingTaskPolicy::WaitingOrClaimedOnly)
    );
    assert_eq!(
        widest_cascade_cancel_policy(
            owner(),
            &[
                inbox(1, 4, Some(3), Some(waiting)),
                inbox(2, 4, Some(3), Some(running)),
                inbox(3, 4, Some(3), Some(waiting)),
            ]
        )
        .expect("three cancels"),
        Some(EndingTaskPolicy::IncludeRunning)
    );
}

/// A node with more dependencies than a stored smallint holds is a contract
/// error, never clamped to `i16::MAX`.
#[test]
fn a_dependency_count_above_the_smallint_range_is_a_defect() {
    assert_eq!(dependency_count_i16(1, 2).expect("two deps"), 2);
    let text = contract_text(
        dependency_count_i16(7, usize::from(i16::MAX as u16) + 1).expect_err("above i16"),
    );
    assert!(text.contains("graph node 7"), "{text}");
    assert!(text.contains("32768"), "{text}");
}

/// The engine once ended such a child with the `IncludeRunning` policy.
#[test]
fn a_cascade_cancel_without_its_policy_is_a_defect() {
    let error = widest_cascade_cancel_policy(owner(), &[inbox(5, 4, Some(3), None)])
        .expect_err("no policy");
    match error {
        BrokerError::RowDecode(RowDecodeError::Shape { reason, .. }) => {
            assert!(reason.contains("inbox item 5"), "{reason}");
        }
        other => panic!("expected a row shape error, got {other}"),
    }
}

const QUEUE: i16 = 1;
const MODE: i16 = 2;

/// The registry row of a queued task, or of a database step task.
fn task_row(kind: i16) -> TaskDispatchMeta {
    let queued = kind == 1;
    TaskDispatchMeta {
        task_name_id: 1,
        kind,
        default_queue: queued.then_some(DefaultQueue {
            queue_id: QUEUE,
            priority: 50,
        }),
        execution_mode: queued.then_some(MODE),
        options_id: 1,
        max_attempts: 1,
        run_limit_id: None,
        run_limit_scope: None,
        run_limit_name: None,
        run_limit_key_field: None,
    }
}

/// The engine once named each of these causes `TASK_NOT_REGISTERED`.
#[test]
fn each_deployment_cause_of_a_task_node_has_its_own_code() {
    let mut reg = RegistryLookup::default();
    let _ = reg.tasks.insert("t.queued".to_owned(), task_row(1));
    let _ = reg.tasks.insert("t.database".to_owned(), task_row(2));
    let _ = reg.queues_by_name.insert("other".to_owned(), (2, 50));
    let _ = reg.attempt_routes.insert((QUEUE, MODE), 7);
    let cause = |task: &str, queue: Option<&str>| {
        let mut spec = GraphTaskNodeSpec::new(task);
        spec.queue_override = queue.map(str::to_owned);
        reg.resolve_task_route(&spec)
            .map(|(route_id, _priority, _task)| route_id)
    };
    assert_eq!(cause("t.queued", None), Ok(7));
    assert_eq!(cause("t.gone", None), Err(DeployCode::TaskNotRegistered));
    assert_eq!(cause("t.database", None), Err(DeployCode::TaskNotQueued));
    assert_eq!(
        cause("t.queued", Some("gone")),
        Err(DeployCode::QueueNotRegistered)
    );
    assert_eq!(
        cause("t.queued", Some("other")),
        Err(DeployCode::QueueNotServedForTaskMode)
    );
}
