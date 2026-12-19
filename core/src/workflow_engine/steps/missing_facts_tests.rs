//! The graph engine takes no fact that its rows do not hold: a run limit key
//! is never the digest of empty text, a child step's policy at its parent's
//! end comes from its shape node, and an unbuilt child that a parent's cancel
//! ends takes the parent's task policy.

use std::collections::BTreeMap;

use chrono::DateTime;
use uuid::Uuid;

use super::*;
use crate::workflow_engine::graph_runtime::{
    GraphChildNodeSpec, GraphEndRule, GraphNodeKind, GraphTaskNodeSpec, ShapeNodeMeta,
};

const LIMIT_ID: i32 = 7;
const LIMIT_NAME: &str = "per_tenant";

fn owner() -> Uuid {
    Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0099)
}

fn limit(scope: Option<RunLimitScope>, name: Option<&str>) -> StepRunLimit<'_> {
    StepRunLimit {
        run_limit_id: LIMIT_ID,
        scope: scope.map(RunLimitScope::as_i16),
        name,
    }
}

fn contract_text(error: BrokerError) -> String {
    match error {
        BrokerError::HistoryReadContract(text) => text,
        other => panic!("expected a read contract error, got {other}"),
    }
}

#[test]
fn an_input_field_limit_with_its_key_digests_the_limit_the_field_and_the_key() {
    let key = step_limit_key(
        limit(Some(RunLimitScope::InputField), Some(LIMIT_NAME)),
        Some("tenant"),
        Some("acme"),
        owner(),
    )
    .expect("a key");
    assert_eq!(
        key,
        StepLimitKey::Known(input_field_limit_key_digest(LIMIT_NAME, "tenant", b"acme"))
    );
}

/// The engine once hashed empty text for a missing key field or key value,
/// so every key of the limit shared one place set.
#[test]
fn an_input_field_limit_without_its_key_makes_no_key_not_the_digest_of_empty_text() {
    for (field, text) in [(None, Some("acme")), (Some("tenant"), None), (None, None)] {
        let key = step_limit_key(
            limit(Some(RunLimitScope::InputField), Some(LIMIT_NAME)),
            field,
            text,
            owner(),
        )
        .expect("an answer");
        assert_eq!(key, StepLimitKey::InputFieldKeyNotGiven);
        assert_ne!(
            key,
            StepLimitKey::Known(input_field_limit_key_digest(
                LIMIT_NAME,
                field.unwrap_or_default(),
                text.unwrap_or_default().as_bytes(),
            ))
        );
    }
}

#[test]
fn a_whole_limit_and_a_creating_run_limit_take_their_own_keys() {
    assert_eq!(
        step_limit_key(
            limit(Some(RunLimitScope::WholeLimit), Some(LIMIT_NAME)),
            None,
            None,
            owner()
        )
        .expect("a key"),
        StepLimitKey::Known(whole_limit_key_digest(LIMIT_NAME))
    );
    assert_eq!(
        step_limit_key(
            limit(Some(RunLimitScope::CreatingRun), Some(LIMIT_NAME)),
            None,
            None,
            owner()
        )
        .expect("a key"),
        StepLimitKey::Known(creating_run_limit_key_digest(owner()))
    );
}

/// The engine once hashed empty text for a missing limit name, and took the
/// whole limit for a missing or unknown scope.
#[test]
fn a_limit_without_its_name_or_scope_is_a_defect_not_a_key() {
    let no_name = contract_text(
        step_limit_key(
            limit(Some(RunLimitScope::WholeLimit), None),
            None,
            None,
            owner(),
        )
        .expect_err("no name"),
    );
    assert!(no_name.contains("run limit 7"), "{no_name}");
    assert!(no_name.contains("has no name"), "{no_name}");
    let no_scope = contract_text(
        step_limit_key(limit(None, Some(LIMIT_NAME)), None, None, owner()).expect_err("no scope"),
    );
    assert!(no_scope.contains("has no scope"), "{no_scope}");
    let unknown = StepRunLimit {
        run_limit_id: LIMIT_ID,
        scope: Some(9),
        name: Some(LIMIT_NAME),
    };
    let unknown_scope =
        contract_text(step_limit_key(unknown, None, None, owner()).expect_err("unknown scope"));
    assert!(unknown_scope.contains("unknown scope 9"), "{unknown_scope}");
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
