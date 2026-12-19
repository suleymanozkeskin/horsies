"""Model rules that the review of the generated layer corrected (M2 to M5, M10, M11). Each expected value is derived from the
promise that the test cites."""

from __future__ import annotations

from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    CancelRun,
    Case,
    ChildNode,
    Event,
    Fault,
    Publish,
    Ref,
    RunStep,
    ScriptOk,
    Sleep,
    StartChild,
    TaskNode,
)
from tests.e2e.generated.model import (
    Choices,
    ChoiceRefused,
    PublishedAnyPrefix,
    Q_START_ORDER_ACROSS_KINDS,
    Q_WAIT_RESOLUTION_ORDER,
    ViewCancelled,
    expect,
    loss_codes_of_mode,
)
from tests.e2e.generated.test_model import (
    CONTINUE,
    ZERO_SEED,
    case_of,
    declared,
    durable,
    graph,
    result,
    task_node,
    work,
)
from tests.e2e.generated.validate import validate


def test_m2_an_attempt_due_in_a_later_window_cannot_have_begun_when_a_graph_ends() -> None:
    """G4 and the lead decision on the ending: no retry starts after the ending. `b` fails its first attempt (before the
    ending), its retry is due one unit later; `a` fails after it and ends the graph. A live case may not pick that the retry
    began."""
    nodes = (
        TaskNode('b', work('r.b', 'gen_task_slow', declared('ERR_A'), ScriptOk()), None, ()),
        task_node('a', 'r.a', None, declared('ERR_A')),
    )
    program = graph('r', nodes, 'b', Ref('a', False), Ref('b', False))
    case = Case(GEN_VERSION, ZERO_SEED, 'live', 'isolated', program, (), ())
    assert validate(case) == (), validate(case)
    refused = expect(case, Choices(picks={'ending_attempts:r.b': '2'}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'ending_attempts:r.b'
    found = result(case)
    assert found.works['r.b'].view == ViewCancelled('parent_ended')
    assert found.works['r.b'].attempts_max == 1


def _lost_case(point: str) -> Case:
    step = RunStep('queued', work('r.s0', 'gen_task_none'), CONTINUE)
    program = durable('r', step)
    case = Case(GEN_VERSION, ZERO_SEED, 'test_runtime', 'isolated', program, (), (Fault(0, point),))
    assert validate(case) == (), validate(case)
    return case


def test_m3_a_lost_attempt_has_an_effect_only_when_a_fault_of_the_case_loses_it_after_its_body() -> None:
    """Design 3.5: `AFTER_BEGIN_COMMIT` loses the attempt before its body ran (no effect); `BEFORE_END_COMMIT` loses it after
    the body (the effect may stand)."""
    lost = Choices(lost_attempts={'r.s0': {1: 'ATTEMPT_LOST_WITH_WORKER'}})
    assert result(_lost_case('AFTER_BEGIN_COMMIT'), lost).works['r.s0'].effect == 'absent'
    assert result(_lost_case('BEFORE_END_COMMIT'), lost).works['r.s0'].effect == 'possible'


def test_m4_a_cancelled_run_keeps_the_publishes_of_the_windows_before_the_cancel() -> None:
    """D28: a publish records its step and updates the published value in one write; a write of an earlier window stands. `r`
    publishes `a` in window 0 and `b` in window 1; the cancel comes in window 2: the value is `b`. A cancel in window 1 comes
    before the work of that window: `b` never ran, and the value is `a`, never nothing."""
    program = durable('r', Publish('a'), Sleep(1), Publish('b'), Sleep(4))
    late = result(case_of(program, Event(2, CancelRun('r', 'LET_RUNNING_STEPS_FINISH'))))
    assert late.runs['r'].published == PublishedAnyPrefix(('a', 'b'), 2)
    early = result(case_of(program, Event(1, CancelRun('r', 'LET_RUNNING_STEPS_FINISH'))))
    assert early.runs['r'].published == PublishedAnyPrefix(('a',), 1)


def test_m10_a_wake_up_that_starts_nodes_of_two_kinds_lists_the_order_question() -> None:
    child = durable('r.c', Sleep(1))
    nodes = (task_node('a', 'r.a'), ChildNode('c', child, None))
    found = result(case_of(graph('r', nodes, 'a', Ref('a', False), Ref('c', False))))
    assert Q_START_ORDER_ACROSS_KINDS in found.assumptions


def test_m11_a_parent_and_its_child_that_wait_in_one_window_list_the_order_question() -> None:
    from tests.e2e.generated.case import ArrivalMember, WaitFirst

    child = durable('r.s0', WaitFirst((ArrivalMember('L1', 'GenNote', None),), 1))
    parent = durable('r', StartChild('H', child, 'CANCEL'), WaitFirst((ArrivalMember('L2', 'GenTight', None),), 1))
    found = result(case_of(parent))
    assert Q_WAIT_RESOLUTION_ORDER in found.assumptions


def test_m6_a_live_case_of_a_shared_mode_may_meet_the_shared_child_code() -> None:
    points = ('CHILD_PROCESS_DIES_IN_BODY',)
    assert 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS' in loss_codes_of_mode('shared_async', points, 'live')
    assert 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS' not in loss_codes_of_mode('shared_async', points, 'test_runtime')
    assert 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS' not in loss_codes_of_mode('isolated', points, 'live')




def test_m1_a_signal_that_an_event_delivered_and_a_member_that_ends_in_the_same_window_may_both_answer_the_wait() -> None:
    """D24, D25: no promise orders a member and a signal. The engine answers a wait with an ended member before any signal
    (`answered_first`), so a signal that was delivered at the start of the window and a member that ends later in it are both
    candidates. The slow task fails in window 0 and its retry ends in window 1, the window of the signal."""
    from tests.e2e.generated.case import ArrivalMember, PendingMember, StartStep, WaitFirst
    from tests.e2e.generated.model import Q_DELIVERED_LOSES_TO_MEMBER
    from tests.e2e.generated.test_model import entries, signal

    step = StartStep('L1', work('r.s0', 'gen_task_slow', declared('ERR_A'), ScriptOk()))
    wait = WaitFirst((PendingMember('L1'), ArrivalMember('L2', 'GenNote', None)), 3)
    case = case_of(durable('r', step, wait), signal(1, 'r', 'GenNote', 'p0'))
    by_signal = result(case, Choices(picks={'wait_first:r:1': 'L2'}))
    assert entries(by_signal)[0]['winner'] == 'L2' and by_signal.left_buffered == {}
    by_member = result(case, Choices(picks={'wait_first:r:1': 'L1'}))
    assert entries(by_member)[0]['winner'] == 'L1'
    assert [f.outcome for f in by_member.signals['r']] == ['delivered']
    assert by_member.left_buffered == {'r': (0,)}
    assert Q_DELIVERED_LOSES_TO_MEMBER in by_member.assumptions
