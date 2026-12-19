"""Package 7 golden cases: signal deliveries and the start order of graph siblings.

Each expected value is derived by hand from the promise it cites, never from the model.
"""

from __future__ import annotations

import dataclasses

from tests.e2e.generated.case import (
    Fault,
    AllOf,
    CancelRun,
    Case,
    ChildNode,
    Durable,
    Event,
    ScriptDeclaredError,
    RunChild,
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
from tests.e2e.generated.model import Choices, EndCancelled, EndCompleted, EndFailed, PickChoice, ViewCancelled, ViewCompleted, ViewEndJoinNotMet, ViewSystem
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
    attempt had begun before `n0` failed, so it stays and ends with the loss code; its body never started (design 3.5,
    `AFTER_BEGIN_COMMIT`), so no effect stands."""
    n1 = TaskNode('n1', Work('r.n1', 'gen_task_none', (ScriptOk(),)), None, ())
    n0 = TaskNode('n0', Work('r.n0', 'gen_task_none', (ScriptRaises(),)), None, ())
    end = GraphEnd('n1', AllOf((Ref('n0', False), Ref('n1', False))))
    case = dataclasses.replace(case_of(Graph('r', (n0, n1), end)), faults=(Fault(0, 'AFTER_BEGIN_COMMIT'),))
    found = result(case, Choices(start_ranks={'r.n1': 0, 'r.n0': 1}, lost_attempts={'r.n1': {1: 'ATTEMPT_LOST_WITH_WORKER'}}))
    assert found.works['r.n1'].view == ViewSystem('ATTEMPT_LOST_WITH_WORKER')
    assert (found.works['r.n1'].attempts_min, found.works['r.n1'].attempts_max) == (1, 1)
    assert found.works['r.n1'].effect == 'absent'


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


# --- outside cancel (R31, R32, CancelCause.CANCELLED_BY_OPERATOR) ----------------------------------------------------


def _cancel(window: int, path: str, steps: str = 'STOP_RUNNING_STEPS') -> Event:
    return Event(window, CancelRun(path, steps))  # type: ignore[arg-type]


def test_g71_an_outside_cancel_ends_the_run_cancelled_by_the_operator() -> None:
    """R31: a cancel with a running-steps policy ends the run `Cancelled`; the cause is the operator
    (`CancelCause.CANCELLED_BY_OPERATOR`). The sleeper has not ended in window 1; the cancel ends it there."""
    found = result(case_of(_sleeper(), _cancel(1, 'r')))
    assert found.runs['r'].end == EndCancelled('operator')
    assert found.runs['r'].end_window == 1
    assert [f.outcome for f in found.signals['r']] == ['applied']


def test_g72_the_cancel_policy_does_not_change_the_result_when_no_attempt_is_running() -> None:
    """R31: the policy names what happens to steps that are running. The cancel is sent at a window start, when no attempt
    is running (the model lists `Q-OPERATOR-CANCEL-RUNNING-STEPS-POLICY-NO-OPEN-ATTEMPT`): both policies give one result."""
    one = result(case_of(_sleeper(), _cancel(1, 'r', 'LET_RUNNING_STEPS_FINISH')))
    other = result(case_of(_sleeper(), _cancel(1, 'r', 'STOP_RUNNING_STEPS')))
    assert one.runs == other.runs
    assert 'Q-OPERATOR-CANCEL-RUNNING-STEPS-POLICY-NO-OPEN-ATTEMPT' in one.assumptions


def test_g73_a_cancel_of_the_parent_cancels_a_cancel_child_and_not_a_keep_running_child() -> None:
    """R32: a cancel cascades to `CANCEL` children; `KEEP_RUNNING` children continue. Both children sleep 3 units; the cancel
    comes in window 1: the first ends cancelled in window 1 (cause: its parent ended), the second ends in window 3."""
    first = Durable('r.s0', 1, (Sleep(3),), ReturnOk())
    second = Durable('r.s1', 1, (Sleep(3),), ReturnOk())
    program = Durable('r', 1, (StartChild('L0', first, 'CANCEL'), StartChild('L1', second, 'KEEP_RUNNING'), Sleep(4)), ReturnOk())
    found = result(case_of(program, _cancel(1, 'r')))
    assert found.runs['r'].end == EndCancelled('operator')
    assert found.runs['r.s0'].end == EndCancelled('parent_ended')
    assert found.runs['r.s0'].end_window == 1
    assert found.runs['r.s1'].end == EndCompleted(found.runs['r.s1'].end.value)  # type: ignore[union-attr]
    assert found.runs['r.s1'].end_window == 3


def test_g74_a_parent_reads_a_child_that_the_operator_cancelled_as_cancelled_by_the_operator() -> None:
    """R48: the child's end reaches the parent typed. The operator cancels the child in window 1; the parent's `RunChild`
    reads `cancelled (operator)` and goes on (`Continue`)."""
    child = Durable('r.s0', 1, (Sleep(3),), ReturnOk())
    program = Durable('r', 1, (RunChild(child, OnFailContinue()),), ReturnOk())
    found = result(case_of(program, _cancel(1, 'r.s0')))
    assert found.runs['r.s0'].end == EndCancelled('operator')
    assert found.runs['r'].end_window == 1
    assert found.runs['r'].end == EndCompleted({'path': 'r', 'entries': [{'i': 0, 's': 'run_child', 'view': {'class': 'cancelled', 'cause': 'operator'}}]})


def test_g75_a_cancel_of_a_slow_retry_that_is_due_stops_the_attempt_that_never_ran() -> None:
    """R31, R18: the step fails in window 0 and its retry is due in window 1 (`gen_task_slow`, one unit). The cancel comes at the
    start of window 1, before the retry runs: the step has 1 attempt and ends cancelled; the effect is absent."""
    step = RunStep('queued', Work('r.s0', 'gen_task_slow', (ScriptDeclaredError('ERR_A'), ScriptOk())), OnFailContinue())
    found = result(case_of(Durable('r', 1, (step,), ReturnOk()), _cancel(1, 'r')))
    assert (found.works['r.s0'].attempts_min, found.works['r.s0'].attempts_max) == (1, 1)
    assert found.works['r.s0'].view == ViewCancelled('parent_ended')
    assert found.works['r.s0'].effect == 'absent'


def test_g76_a_cancel_of_an_ended_run_is_refused_as_ended_and_a_cancelled_run_has_a_pick() -> None:
    """R38 (typed refusal `RunAlreadyEnded` of a command on an ended run), Q-CANCEL-OF-AN-ENDED-RUN-ANSWER: a cancel after the run
    completed is `run_already_ended`. A cancel of a run that ended cancelled has two allowed words; the pick decides."""
    late = result(case_of(Durable('r', 1, (), ReturnOk()), _cancel(1, 'r')))
    assert [f.outcome for f in late.signals['r']] == ['run_already_ended']
    assert 'Q-CANCEL-OF-AN-ENDED-RUN-ANSWER' in late.assumptions
    picks = {'cancel_answer:1': 'already_in_target_state'}
    twice = result(case_of(_sleeper(), _cancel(1, 'r'), _cancel(2, 'r')), Choices(picks=picks))
    assert [f.outcome for f in twice.signals['r']] == ['applied', 'already_in_target_state']
    other = result(case_of(_sleeper(), _cancel(1, 'r'), _cancel(2, 'r')), Choices(picks={'cancel_answer:1': 'run_already_ended'}))
    assert [f.outcome for f in other.signals['r']] == ['applied', 'run_already_ended']


def test_g77_a_cancel_of_a_run_that_never_existed_is_not_sent() -> None:
    """R14 and R38 (a command to an id with no run: `RunNotFound`, the driver word `not_sent`): the child was made in the cancel
    window of its parent and its start was refused (a pick, as for a signal, g66). The cancel in window 1 finds no run."""
    child = Durable('r.s0', 1, (Sleep(3),), ReturnOk())
    program = Durable('r', 1, (StartChild('L1', child, 'CANCEL'),), ReturnOk())
    case = case_of(program, _cancel(1, 'r.s0'))
    assert [f.outcome for f in result(case, Choices(picks={'run_exists:r.s0': 'never_existed'})).signals['r.s0']] == ['not_sent']
    exists = result(case, Choices(picks={'run_exists:r.s0': 'exists', 'cancel_answer:0': 'run_already_ended'}))
    assert [f.outcome for f in exists.signals['r.s0']] == ['run_already_ended']


def test_g78_a_cancel_child_whose_timer_is_due_in_the_cancel_window_may_have_run_its_next_step_first() -> None:
    """R32 (the cascade to a `CANCEL` child), R18: the cancel of the root is atomic with the root's own steps, not with the
    child's wake-up. The child sleeps 1 unit and then runs a step; the cancel comes in window 1, when the sleep ends: the
    child may have started its step before the cascade reached it (the pick `cancel_race`). A step that began is cancelled,
    so its effect is only possible."""
    child = Durable('r.s0', 1, (Sleep(1), RunStep('queued', Work('r.s0.s1', 'gen_task_none', (ScriptOk(),)), OnFailContinue())), ReturnOk())
    program = Durable('r', 1, (RunChild(child, OnFailContinue()),), ReturnOk())
    case = case_of(program, _cancel(1, 'r'))
    taken = result(case, Choices(picks={'cancel_race:r.s0': 'natural'}))
    assert taken.runs['r.s0'].end == EndCompleted({'path': 'r.s0', 'entries': taken.runs['r.s0'].end.value['entries']})  # type: ignore[union-attr, index]
    cancelled = result(case, Choices(picks={'cancel_race:r.s0': 'cancelled'}))
    assert cancelled.runs['r.s0'].end == EndCancelled('parent_ended')
    race = next(c for c in cancelled.choice_points if isinstance(c, PickChoice) and c.key == 'cancel_race:r.s0')
    assert race.allowed == frozenset({'natural', 'cancelled'})
