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
    OnFailReturnOutcome,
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
    EndFailed,
    PublishedAnyPrefix,
    ViewCancelled,
    ViewCompleted,
    ViewDeclared,
    ViewOutcomeReturned,
    expect,
    loss_codes_of_mode,
)
from tests.e2e.generated.test_model import (
    CONTINUE,
    OK,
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
    """No retry starts after the ending. `b` fails its first attempt (before the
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


def test_a_database_step_selects_its_script_by_counted_body_start_and_a_commit_fault_adds_one() -> None:
    """O11: a database step body selects its script entry by its counted body start. A fired
    `BEFORE_DATABASE_STEP_COMMIT` rolls the attempt back and its body runs again: the extra start selects the next
    script entry, the attempt ends with that entry, and a retry counts the next body start after it."""
    step = RunStep('database', work('r.s0', 'gen_db_step_retry', OK, declared('ERR_B')), OnFailReturnOutcome())
    case = Case(
        GEN_VERSION,
        ZERO_SEED,
        'test_runtime',
        'isolated',
        durable('r', step),
        (),
        (Fault(0, 'BEFORE_DATABASE_STEP_COMMIT'),),
    )
    assert validate(case) == (), validate(case)
    plain = result(case)
    assert plain.works['r.s0'].view == ViewCompleted()
    assert (plain.works['r.s0'].attempts_min, plain.works['r.s0'].attempts_max) == (1, 1)
    shifted = result(case, Choices(extra_database_starts={'r.s0': {1: 1}}))
    assert shifted.works['r.s0'].view == ViewDeclared('ERR_B')
    assert (shifted.works['r.s0'].attempts_min, shifted.works['r.s0'].attempts_max) == (2, 2)
    assert isinstance(shifted.runs['r'].end, EndFailed)
    assert shifted.runs['r'].end.view == ViewOutcomeReturned(ViewDeclared('ERR_B'))


def test_extra_body_starts_belong_to_a_database_step_and_to_an_attempt_that_ran() -> None:
    """A queued step has no counted body start, an extra start count is not negative and an attempt that never ran has
    no extra start: the model refuses each choice with its subject."""
    queued = case_of(durable('r', RunStep('queued', work('r.s0'), OnFailReturnOutcome())))
    refused = expect(queued, Choices(extra_database_starts={'r.s0': {1: 1}}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'r.s0' and 'database step' in refused.cause
    database = case_of(
        durable('r', RunStep('database', work('r.s0', 'gen_db_step', OK), OnFailReturnOutcome()))
    )
    negative = expect(database, Choices(extra_database_starts={'r.s0': {1: -1}}))
    assert isinstance(negative, ChoiceRefused) and negative.subject == 'r.s0' and 'negative' in negative.cause
    never_ran = expect(database, Choices(extra_database_starts={'r.s0': {2: 1}}))
    assert isinstance(never_ran, ChoiceRefused) and never_ran.subject == 'r.s0' and 'never ran' in never_ran.cause
    unused = expect(database, Choices(extra_database_starts={'r.s9': {1: 1}}))
    assert isinstance(unused, ChoiceRefused) and unused.subject == 'r.s9'


def test_m4_a_cancelled_run_keeps_the_publishes_of_the_windows_before_the_cancel() -> None:
    """D28: a publish records its step and updates the published value in one write; a write of an earlier window stands. `r`
    publishes `a` in window 0 and `b` in window 1; the cancel comes in window 2: the value is `b`. A cancel in window 1 comes
    before the work of that window: `b` never ran, and the value is `a`, never nothing."""
    program = durable('r', Publish('a'), Sleep(1), Publish('b'), Sleep(4))
    late = result(case_of(program, Event(2, CancelRun('r', 'LET_RUNNING_STEPS_FINISH'))))
    assert late.runs['r'].published == PublishedAnyPrefix(('a', 'b'), 2)
    early = result(case_of(program, Event(1, CancelRun('r', 'LET_RUNNING_STEPS_FINISH'))))
    assert early.runs['r'].published == PublishedAnyPrefix(('a',), 1)


def test_m10_a_wake_up_that_starts_nodes_of_two_kinds_uses_declaration_order_and_no_question() -> None:
    child = durable('r.c', Sleep(1))
    nodes = (task_node('a', 'r.a'), ChildNode('c', child, None))
    found = result(case_of(graph('r', nodes, 'a', Ref('a', False), Ref('c', False))))
    assert found.assumptions == frozenset()
    assert found.runs['r.c'].started_window == 0


def test_m11_a_parent_and_its_child_that_wait_in_one_window_resolve_the_descendant_first() -> None:
    from tests.e2e.generated.case import ArrivalMember, WaitFirst

    child = durable('r.s0', WaitFirst((ArrivalMember('L1', 'GenNote', None),), 1))
    parent = durable('r', StartChild('H', child, 'CANCEL'), WaitFirst((ArrivalMember('L2', 'GenTight', None),), 1))
    found = result(case_of(parent))
    assert found.assumptions == frozenset()
    assert found.runs['r.s0'].end_window == 1


def test_m6_a_live_case_of_a_shared_mode_may_meet_the_shared_child_code() -> None:
    points = ('CHILD_PROCESS_DIES_IN_BODY',)
    assert 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS' in loss_codes_of_mode('shared_async', points, 'live')
    assert 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS' not in loss_codes_of_mode('shared_async', points, 'test_runtime')
    assert 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS' not in loss_codes_of_mode('isolated', points, 'live')




def test_m1_a_signal_that_an_event_delivered_and_a_member_that_ends_in_the_same_window_gives_the_member() -> None:
    """The lead decided a member end wins over a delivered signal in the same window; the signal stays buffered."""
    from tests.e2e.generated.case import ArrivalMember, PendingMember, StartStep, WaitFirst
    from tests.e2e.generated.test_model import entries, signal

    step = StartStep('L1', work('r.s0', 'gen_task_slow', declared('ERR_A'), ScriptOk()))
    wait = WaitFirst((PendingMember('L1'), ArrivalMember('L2', 'GenNote', None)), 3)
    case = case_of(durable('r', step, wait), signal(1, 'r', 'GenNote', 'p0'))
    by_member = result(case)
    assert entries(by_member)[0]['winner'] == 'L1'
    assert [f.outcome for f in by_member.signals['r']] == ['delivered']
    assert by_member.signals['r'][0].consumed_by is None
    assert by_member.left_buffered == {'r': (0,)}
    assert by_member.assumptions == frozenset()
