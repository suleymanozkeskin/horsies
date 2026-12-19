"""Package 7 golden cases: signal deliveries and the start order of graph siblings.

Each expected value is derived by hand from the promise it cites, never from the model.
"""

from __future__ import annotations

from tests.e2e.generated.case import (
    AllOf,
    Case,
    ChildNode,
    Durable,
    Graph,
    GraphEnd,
    OnFailContinue,
    OnFailReturnOutcome,
    Ref,
    ReturnOk,
    RunStep,
    ScriptOk,
    ScriptRaises,
    Sleep,
    StartChild,
    TaskNode,
    Work,
)
from tests.e2e.generated.model import Choices, EndFailed, PickChoice, ViewCancelled, ViewCompleted, ViewEndJoinNotMet, ViewSystem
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


# --- the start order of sibling child runs, and a run that never existed --------------------------------------------


def _two_child_nodes() -> Graph:
    """Child nodes `c0` and `c1` are ready together. Each child runs one step. `c0`'s step raises and its child returns that
    outcome; `c1`'s step is fine. The end join needs both children to complete."""
    c0 = ChildNode(
        'c0', Durable('r.c0', 1, (RunStep('queued', Work('r.c0.s0', 'gen_task_none', (ScriptRaises(),)), OnFailReturnOutcome()),), ReturnOk()), None
    )
    c1 = ChildNode('c1', Durable('r.c1', 1, (RunStep('queued', Work('r.c1.s0', 'gen_task_none', (ScriptOk(),)), OnFailContinue()),), ReturnOk()), None)
    end = GraphEnd('c1', AllOf((Ref('c0', False), Ref('c1', False))))
    return Graph('r', (c0, c1), end)


def test_g61_a_sibling_child_that_began_after_the_failing_one_never_runs() -> None:
    """G4, G9: `c0`'s child fails, so the end join cannot hold and the graph enters its ending. The engine began the step of
    `r.c0` (rank 0) and never began the step of `r.c1`: nothing in `r.c1` had begun when the ending cancelled it, so its step
    ends cancelled. The child `r.c1` was made in the window of the cancel, so its step may have run: its effect is only
    possible (D18)."""
    found = result(case_of(_two_child_nodes()), Choices(start_ranks={'r.c0.s0': 0}))
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())
    assert found.works['r.c1.s0'].view == ViewCancelled('parent_ended')
    assert found.works['r.c1.s0'].effect == 'possible'


def test_g62_a_sibling_child_that_began_first_completes_before_the_ending() -> None:
    """G4, G9: the engine began the step of `r.c1` first (rank 0) and the step of `r.c0` second (rank 1): the child of `c1` had
    ended when the failure of `c0` decided the join, so its step keeps its end and its effect. The order of sibling child
    runs is a pick, as the order of sibling task nodes is (g43)."""
    found = result(case_of(_two_child_nodes()), Choices(start_ranks={'r.c1.s0': 0, 'r.c0.s0': 1}))
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())
    assert found.works['r.c1.s0'].view == ViewCompleted()
    assert found.works['r.c1.s0'].effect == 'required'


def test_g63_a_node_whose_first_attempt_was_lost_at_its_begin_is_ordered_by_its_begin_rank() -> None:
    """D05, G4: the first attempt of `n1` (no retry) was lost at its begin by a fault: its body never started. The begin of
    `n1` was the first of the case (rank 0), before `n0` (rank 1). No rule sorts a lost begin first: the rank decides. The
    attempt had begun before `n0` failed, so it stays and ends with the loss code; its effect is only possible."""
    n1 = TaskNode('n1', Work('r.n1', 'gen_task_none', (ScriptOk(),)), None, ())
    n0 = TaskNode('n0', Work('r.n0', 'gen_task_none', (ScriptRaises(),)), None, ())
    end = GraphEnd('n1', AllOf((Ref('n0', False), Ref('n1', False))))
    found = result(
        case_of(Graph('r', (n0, n1), end)),
        Choices(start_ranks={'r.n1': 0, 'r.n0': 1}, lost_attempts={'r.n1': {1: 'ATTEMPT_LOST_WITH_WORKER'}}),
    )
    assert found.works['r.n1'].view == ViewSystem('ATTEMPT_LOST_WITH_WORKER')
    assert (found.works['r.n1'].attempts_min, found.works['r.n1'].attempts_max) == (1, 1)
    assert found.works['r.n1'].effect == 'possible'


def test_g64_a_node_whose_first_attempt_began_after_the_failing_one_is_cancelled_with_no_attempt() -> None:
    """G4, G9: the same case, but the begin of `n0` was first (rank 0) and the begin of `n1` second (rank 1): `n0` failed and
    decided the join before `n1` began, so `n1` has no attempt and ends cancelled."""
    n1 = TaskNode('n1', Work('r.n1', 'gen_task_none', (ScriptOk(),)), None, ())
    n0 = TaskNode('n0', Work('r.n0', 'gen_task_none', (ScriptRaises(),)), None, ())
    end = GraphEnd('n1', AllOf((Ref('n0', False), Ref('n1', False))))
    found = result(case_of(Graph('r', (n0, n1), end)), Choices(start_ranks={'r.n0': 0}))
    assert found.works['r.n1'].view == ViewCancelled('parent_ended')
    assert found.works['r.n1'].attempts_max == 0
    assert found.works['r.n1'].effect == 'absent'


def _signal_to_a_cancelled_child() -> Case:
    """The root starts a `CANCEL` child in window 0 and returns: the child is cancelled in window 0, the window of its start
    (it is `possible`). A signal for it arrives in window 1."""
    child = Durable('r.s0', 1, (Sleep(3),), ReturnOk())
    program = Durable('r', 1, (StartChild('L1', child, 'CANCEL'),), ReturnOk())
    return case_of(program, signal(1, 'r.s0', 'GenNote', 'p'))


def test_g65_a_signal_to_a_run_that_was_made_in_a_cancel_window_and_exists_finds_it_ended() -> None:
    """R14: a run that ended refuses a send with `SignalRefusedWorkflowRunEnded`. The run exists and ended cancelled."""
    found = result(_signal_to_a_cancelled_child(), Choices(picks={'run_exists:r.s0': 'exists'}))
    assert [f.outcome for f in found.signals['r.s0']] == ['run_ended']


def test_g66_a_signal_to_a_run_that_never_existed_is_not_sent() -> None:
    """R14: a send to an id with no run answers `RunNotFound` (the driver word `not_sent`). The start of the child was refused
    in the cancel window (D18): the run never existed, so nothing ended and no `run_ended` answer is possible."""
    found = result(_signal_to_a_cancelled_child(), Choices(picks={'run_exists:r.s0': 'never_existed'}))
    assert [f.outcome for f in found.signals['r.s0']] == ['not_sent']
    options = next(c for c in found.choice_points if isinstance(c, PickChoice) and c.key == 'run_exists:r.s0')
    assert options.allowed == frozenset({'exists', 'never_existed'})
