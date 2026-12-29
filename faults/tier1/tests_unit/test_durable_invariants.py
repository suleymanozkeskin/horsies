"""Unit tests of the durable-run invariants INV-8 to INV-11 on planted rows."""

from __future__ import annotations

from faults.tier1.harness.invariants import (
    ChildEndPolicy,
    ChildOwnershipRow,
    ChildStepReferenceRow,
    DurableInvariantFacts,
    DurableOrphanOpenWaitRow,
    DurableSegmentRunRow,
    DurableSegmentStepRow,
    DurableWaitStepRow,
    DurableWakeRow,
    durable_child_policy_from_static_input,
    evaluate_durable_invariants,
    evaluate_inv8_durable_wake_ups,
    evaluate_inv9_durable_waits,
    evaluate_inv10_segments,
    evaluate_inv11_child_ownership,
    graph_child_policy_from_shape_nodes,
)


def test_inv8_accepts_wakeup_open_wait_or_work_step_and_plants_stranded_run() -> None:
    assert evaluate_inv8_durable_wake_ups(
        (
            DurableWakeRow('d1', 1, True, False, False),
            DurableWakeRow('d2', 1, False, True, False),
            DurableWakeRow('d3', 4, False, False, True),
            DurableWakeRow('d4', 2, False, False, False),
            DurableWakeRow('d5', 3, False, False, False),
        ),
    ) == []
    assert evaluate_inv8_durable_wake_ups(
        (DurableWakeRow('d6', 1, False, False, False),),
    ) == [
        'INV-8 durable run d6 (state=1) has no queued wake-up, open wait or open work step',
    ]
    assert evaluate_inv8_durable_wake_ups(
        (DurableWakeRow('d7', 4, False, False, False),),
    ) == [
        'INV-8 durable run d7 (state=4) has no queued wake-up, open wait or open work step',
    ]


def test_inv9_accepts_resolved_and_open_with_reason_and_plants_violations() -> None:
    good = (
        DurableWaitStepRow('d1', 1, 13, 4, False, None, True, 0, 0, 0),
        DurableWaitStepRow('d1', 2, 5, 4, True, None, False, 0, 0, 0),
        DurableWaitStepRow('d1', 3, 14, 3, True, 14, False, 0, 1, 1),
        DurableWaitStepRow('d1', 4, 13, 3, False, 13, False, 1, 0, 0),
        DurableWaitStepRow('d1', 5, 14, 3, False, 14, False, 0, 0, 1),
    )
    assert evaluate_inv9_durable_waits(good, ()) == []
    assert evaluate_inv9_durable_waits(
        (
            DurableWaitStepRow('d2', 1, 13, 3, False, None, False, 1, 0, 0),
            DurableWaitStepRow('d2', 2, 13, 3, True, 14, False, 0, 0, 0),
            DurableWaitStepRow('d2', 3, 14, 3, False, 14, False, 0, 0, 0),
        ),
        (),
    ) == [
        'INV-9 open durable wait step d2:1 (kind=13) has no open wait row',
        'INV-9 open durable wait step d2:2 (kind=13) has open wait row kind=14',
        'INV-9 open durable wait step d2:3 (kind=14) has no due time, open work member or change waiter',
    ]
    assert evaluate_inv9_durable_waits(
        (
            DurableWaitStepRow('d3', 1, 14, 4, True, 14, True, 0, 1, 1),
            DurableWaitStepRow('d3', 2, 13, 4, False, None, False, 0, 0, 0),
        ),
        (DurableOrphanOpenWaitRow('d3', 9, 15),),
    ) == [
        'INV-9 resolved durable wait step d3:1 still has an open wait row',
        'INV-9 resolved durable wait step d3:1 still has 1 wait answer rows',
        'INV-9 resolved durable wait step d3:1 still has 1 change waiter rows',
        'INV-9 resolved durable wait step d3:2 (kind=13) has no outcome row',
        'INV-9 open wait row for durable run d3 step 9 (kind=15) has no matching wait step',
    ]


def test_inv10_accepts_contiguous_segments_and_plants_gaps_boundaries_and_input() -> None:
    good_run = DurableSegmentRunRow('d1', 2, 2, 3, 1)
    good_steps = (
        DurableSegmentStepRow('d1', 1, 1, 4),
        DurableSegmentStepRow('d1', 2, 1, 4),
        DurableSegmentStepRow('d1', 3, 2, 3),
    )
    assert evaluate_inv10_segments((good_run,), good_steps) == []
    assert evaluate_inv10_segments(
        (DurableSegmentRunRow('d2', 2, 1, 3, 0),),
        (DurableSegmentStepRow('d2', 1, 1, 4),),
    ) == [
        'INV-10 durable run d2 has segment=2 but 0 NEW_SEGMENT wake-ups (expected 1)',
    ]
    assert evaluate_inv10_segments(
        (DurableSegmentRunRow('d3', 2, 1, 3, 1),),
        (DurableSegmentStepRow('d3', 1, 1, 3),),
    ) == [
        'INV-10 sealed segment step d3:1 (segment=1) is still open (state=3)',
    ]
    assert evaluate_inv10_segments(
        (DurableSegmentRunRow('d4', 2, 2, 3, 1),),
        (DurableSegmentStepRow('d4', 1, 1, 4),),
    ) == [
        'INV-10 durable run d4 prior steps end at step 1 but segment_first_seq=2',
    ]
    assert evaluate_inv10_segments(
        (DurableSegmentRunRow('d5', 2, 2, 3, 1),),
        (
            DurableSegmentStepRow('d5', 2, 1, 4),
            DurableSegmentStepRow('d5', 2, 2, 3),
        ),
    ) == [
        'INV-10 current segment step d5:2 begins at or before segment_first_seq=2',
    ]
    assert evaluate_inv10_segments(
        (DurableSegmentRunRow('d6', 1, 0, 0, 0),),
        (DurableSegmentStepRow('d6', 1, None, 3),),
    ) == [
        'INV-10 durable run d6 has no carried input state',
        'INV-10 durable step d6:1 has segment=None outside 1..1',
    ]
    assert evaluate_inv10_segments((DurableSegmentRunRow('d7', 0, 0, 3, 0),), ()) == [
        'INV-10 durable run d7 has invalid segment=0',
    ]


def test_inv11_accepts_owned_children_and_plants_orphans_and_uncancelled_child() -> None:
    good_children = (
        ChildOwnershipRow('c1', 'd1', 1, 7, 7, 4, True, ChildEndPolicy.CANCEL),
        ChildOwnershipRow('c2', 'd2', 2, 1, 1, 4, True, ChildEndPolicy.CANCEL),
        ChildOwnershipRow('c3', 'd3', 3, 1, 8, 4, True, ChildEndPolicy.KEEP_RUNNING),
    )
    good_refs = (ChildStepReferenceRow('d1', 1, 'c1', 'd1', 1),)
    assert evaluate_inv11_child_ownership(good_children, good_refs) == []
    assert evaluate_inv11_child_ownership(
        (
            ChildOwnershipRow('c4', None, 1, 1, None, None, False, ChildEndPolicy.UNKNOWN),
            ChildOwnershipRow('c5', 'd4', 2, 1, 7, None, False, ChildEndPolicy.UNKNOWN),
            ChildOwnershipRow('c6', 'd5', 3, 1, 1, 1, True, ChildEndPolicy.CANCEL),
            ChildOwnershipRow('c7', 'd6', 4, 1, 1, 4, False, ChildEndPolicy.CANCEL),
            ChildOwnershipRow('c8', 'd7', 5, 1, 1, 4, True, ChildEndPolicy.UNKNOWN),
            ChildOwnershipRow('c9', 'd8', 6, 3, 9, 4, True, ChildEndPolicy.CANCEL),
        ),
        (
            ChildStepReferenceRow('d9', 7, 'c10', None, None),
            ChildStepReferenceRow('d10', 8, 'c11', 'd11', 9),
        ),
    ) == [
        'INV-11 child run c4 names missing parent run None',
        'INV-11 child run c5 has no parent step d4:2',
        'INV-11 child run c6 parent step d5:3 has kind 1 (expected 4)',
        'INV-11 child run c7 parent step d6:4 does not name it',
        'INV-11 child run c8 parent step d7:5 has unreadable child end policy',
        'INV-11 ended parent run d8 left child run c9 open (state=3, policy=CANCEL)',
        'INV-11 parent step d9:7 names child run c10 that does not exist',
        'INV-11 parent step d10:8 names child run c11 whose parent is d11:9',
    ]


def test_child_policy_decoders_read_hds1_and_graph_shape_json() -> None:
    assert durable_child_policy_from_static_input(b'HDS1\x00rest') is ChildEndPolicy.CANCEL
    assert durable_child_policy_from_static_input(b'HDS1\x01rest') is ChildEndPolicy.KEEP_RUNNING
    assert durable_child_policy_from_static_input(b'NOPE\x01') is ChildEndPolicy.UNKNOWN
    assert durable_child_policy_from_static_input(None) is ChildEndPolicy.UNKNOWN
    nodes = (
        b'[{"step_seq":2,"kind":{"ChildWorkflow":{"when_parent_ends":"KeepRunning"}}},'
        b'{"step_seq":3,"kind":{"ChildWorkflow":{"when_parent_ends":"Cancel"}}}]'
    )
    assert graph_child_policy_from_shape_nodes(nodes, 2) is ChildEndPolicy.KEEP_RUNNING
    assert graph_child_policy_from_shape_nodes(nodes, 3) is ChildEndPolicy.CANCEL
    assert graph_child_policy_from_shape_nodes(nodes, 9) is ChildEndPolicy.UNKNOWN
    assert graph_child_policy_from_shape_nodes(b'not json', 2) is ChildEndPolicy.UNKNOWN


def test_evaluate_durable_invariants_combines_all_four_checks() -> None:
    facts = DurableInvariantFacts(
        wake_rows=(DurableWakeRow('d1', 1, True, False, False),),
        wait_steps=(DurableWaitStepRow('d1', 1, 13, 4, False, None, True, 0, 0, 0),),
        orphan_open_waits=(),
        segment_runs=(DurableSegmentRunRow('d1', 1, 0, 2, 0),),
        segment_steps=(DurableSegmentStepRow('d1', 1, 1, 4),),
        child_rows=(),
        child_step_references=(),
    )
    assert evaluate_durable_invariants(facts) == []
