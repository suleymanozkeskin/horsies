"""Package 7 golden cases: signal deliveries and the start order of graph siblings.

Each expected value is derived by hand from the promise it cites, never from the model.
"""

from __future__ import annotations

from tests.e2e.generated.case import (
    AllOf,
    Durable,
    Graph,
    GraphEnd,
    Ref,
    ReturnOk,
    ScriptOk,
    ScriptRaises,
    Sleep,
    TaskNode,
    Work,
)
from tests.e2e.generated.model import Choices, EndFailed, ViewCancelled, ViewEndJoinNotMet
from tests.e2e.generated.test_model import case_of, result, signal


def _sleeper() -> Durable:
    return Durable('r', 1, (Sleep(3),), ReturnOk())


def test_g56_a_known_dedup_key_with_another_payload_is_a_conflict() -> None:
    """R14: the same dedup key with the same payload is a Duplicate, with another payload a `SignalDedupKeyConflict`.
    The first send is buffered (the run sleeps); the second repeats the key with payload p1: conflict. Nothing is buffered
    for it, so one signal is left at the end."""
    events = (signal(0, 'r', 'GenNote', 'p0', dedup='d'), signal(1, 'r', 'GenNote', 'p1', dedup='d'))
    found = result(case_of(_sleeper(), *events))
    assert [f.outcome for f in found.signals['r']] == ['buffered', 'conflict']
    assert found.left_buffered == {'r': (0,)}


def test_g57_a_conflict_does_not_hide_a_later_duplicate() -> None:
    """R14: the key still stands for its first send. A third send that repeats the first payload is a Duplicate."""
    events = (
        signal(0, 'r', 'GenNote', 'p0', dedup='d'),
        signal(1, 'r', 'GenNote', 'p1', dedup='d'),
        signal(2, 'r', 'GenNote', 'p0', dedup='d'),
    )
    found = result(case_of(_sleeper(), *events))
    assert [f.outcome for f in found.signals['r']] == ['buffered', 'conflict', 'duplicate']


def test_g58_a_dedup_key_with_another_payload_after_the_run_ended_is_a_conflict() -> None:
    """R14: the key is looked up before the state of the run (the engine answers a known key `duplicate` after the end, g55;
    the same lookup gives `conflict` for another payload). The question id is listed."""
    events = (signal(0, 'r', 'GenNote', 'p0', dedup='d'), signal(1, 'r', 'GenNote', 'p1', dedup='d'))
    found = result(case_of(Durable('r', 1, (), ReturnOk()), *events))
    assert [f.outcome for f in found.signals['r']] == ['buffered', 'conflict']
    assert 'Q-DUPLICATE-AFTER-RUN-END' in found.assumptions


def _siblings() -> Graph:
    """Two root task nodes. n0 raises, n1 is fine. Both end the graph's join: all of [n0 completed, n1 completed]."""
    failing = TaskNode('n0', Work('r.n0', 'gen_task_none', (ScriptRaises(),)), None, ())
    fine = TaskNode('n1', Work('r.n1', 'gen_task_none', (ScriptOk(),)), None, ())
    end = GraphEnd('n1', AllOf((Ref('n0', False), Ref('n1', False))))
    return Graph('r', (failing, fine), end)


def test_g59_a_sibling_that_never_started_is_after_every_sibling_that_did() -> None:
    """G4, G9: a graph whose end join cannot hold enters its ending; an attempt queued and not begun ends cancelled. n0 raises.
    The engine began n0 at position 5 of the ledger and never began n1: n1 was queued after n0, so the ending cancelled it."""
    found = result(case_of(_siblings()), Choices(start_ranks={'r.n0': 5}))
    assert found.works['r.n1'].view == ViewCancelled('parent_ended')
    assert found.works['r.n1'].effect == 'absent'
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())


def test_g60_a_sibling_that_began_first_completes_before_the_ending() -> None:
    """G4, G9: the engine began n1 first (position 0) and n0 second (position 1): n1 had ended when n0's failure ended the
    join, so n1 keeps its end Completed and its effect."""
    found = result(case_of(_siblings()), Choices(start_ranks={'r.n1': 0, 'r.n0': 1}))
    assert found.works['r.n1'].effect == 'required'
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())
