"""Model rules that the review of the generated layer corrected (M2 to M5, M10, M11). Each expected value is derived from the
promise that the test cites."""

from __future__ import annotations

from typing import Final

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    BodyRaises,
    CancelRun,
    Case,
    ChildNode,
    Durable,
    Event,
    Fault,
    Graph,
    OnFailReturnOutcome,
    PaletteTaskName,
    Publish,
    Ref,
    RunChild,
    RunStep,
    ScriptOk,
    Send,
    Sleep,
    StartChild,
    StartRun,
    StartStep,
    StartStepList,
    Stmt,
    StopSteps,
    TaskNode,
    WaitAll,
)
from tests.e2e.generated.model import (
    Choices,
    ChoiceRefused,
    EndCancelled,
    EndFailed,
    PublishedAnyPrefix,
    View,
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
    run_step,
    task_node,
    work,
)
from tests.e2e.generated.validate import closing_window, validate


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


# --- work of a kept run that a cancel may have kept from being made (D16p, D18p) ------------------------------------

KEPT_RUNS: Final[tuple[str, ...]] = ('r.s0.s1.s3', 'r.s0.s1.s4')
KEPT_WORKS: Final[tuple[str, ...]] = ('r.s0.s1.s1', 'r.s0.s1.s2', 'r.s0.s1.s3.s0', 'r.s0.s1.s4.s0')


def _kept_run_that_works_in_a_later_window() -> Case:
    """`r` ends in window 0 and cancels `r.s0`, which may not have started its kept child `r.s0.s1` by then. In window 1 the kept
    run makes a step, a send, a child run and a started run."""
    kept = durable(
        'r.s0.s1',
        Sleep(1),
        run_step('r.s0.s1.s1'),
        Send(work('r.s0.s1.s2'), None),
        RunChild(durable('r.s0.s1.s3', run_step('r.s0.s1.s3.s0')), CONTINUE),
        StartRun(durable('r.s0.s1.s4', run_step('r.s0.s1.s4.s0')), None),
    )
    cancelled = durable('r.s0', StartChild('L1', kept, 'KEEP_RUNNING'))
    return case_of(durable('r', StartChild('L1', cancelled, 'CANCEL')))


def test_a_kept_run_that_never_existed_makes_nothing_in_a_later_window() -> None:
    """D16p, D18p: the cancel came before `r.s0` started its kept child. That run never existed, so no step, send, child or
    started run of it exists either, in any window."""
    absent = {f'run_exists:{path}': 'never_existed' for path in ('r.s0.s1', *KEPT_RUNS)}
    found = result(_kept_run_that_works_in_a_later_window(), Choices(picks=absent))
    assert [found.runs[path].possible for path in KEPT_RUNS] == [True, True]
    for path in KEPT_WORKS:
        expected = found.works[path]
        assert (expected.may_not_exist, expected.attempts_min, expected.effect) == (True, 0, 'possible'), path


def test_a_kept_run_that_exists_goes_on_and_makes_everything() -> None:
    """D16p: a `KEEP_RUNNING` child goes on. The engine made it, so all that it makes in window 1 must exist: a kept run that
    stopped with its maker is a finding."""
    present = {f'run_exists:{path}': 'exists' for path in ('r.s0.s1', *KEPT_RUNS)}
    found = result(_kept_run_that_works_in_a_later_window(), Choices(picks=present))
    assert [found.runs[path].possible for path in KEPT_RUNS] == [False, False]
    assert [point.key for point in found.choice_points].count('run_exists:r.s0.s1') == 1
    for path in KEPT_WORKS:
        expected = found.works[path]
        assert (expected.may_not_exist, expected.attempts_min, expected.effect) == (False, 1, 'required'), path


# --- the open steps of a body that raised (D34p) -------------------------------------------------------------------


def _raising_root(*body: Stmt) -> Case:
    root = Durable('r', 1, body, BodyRaises())
    return case_of(root, Event(closing_window(root), CancelRun('r', 'STOP_RUNNING_STEPS')))


@pytest.mark.parametrize(
    ('begun', 'view', 'effect'),
    [(0, ViewCancelled('parent_ended'), 'absent'), (1, ViewCompleted(), 'required')],
)
def test_a_step_queued_beside_the_last_waited_step_may_have_begun_when_the_body_raises(
    begun: int, view: View, effect: str
) -> None:
    """D34p, G1: one wake-up queues `r.s0` and `r.s1`, and they begin in any order. The end of `r.s1` wakes the body, which
    raises. `r.s0` has run when it began first; else it keeps its state and waits for the cancel."""
    case = _raising_root(StartStep('L1', work('r.s0')), run_step('r.s1'))
    found = result(case, Choices(picks={'quarantine_attempts:r.s0': str(begun)})).works['r.s0']
    assert (found.view, found.attempts_min, found.attempts_max, found.effect) == (view, begun, begun, effect)


def test_a_retry_of_an_open_step_does_not_begin_after_the_body_raised() -> None:
    """D34p: the open step keeps its state. `r.s0` failed its first attempt in window 0; its retry is due in window 1, after the
    raise, and never begins. An engine that ran it broke the rule."""
    case = _raising_root(StartStep('L1', work('r.s0', 'gen_task_slow', declared('ERR_A'), OK)), run_step('r.s1'))
    found = result(case, Choices(picks={'quarantine_attempts:r.s0': '1'})).works['r.s0']
    assert (found.view, found.attempts_min, found.attempts_max) == (ViewCancelled('parent_ended'), 1, 1)
    assert found.effect == 'absent'
    refused = expect(case, Choices(picks={'quarantine_attempts:r.s0': '2'}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'quarantine_attempts:r.s0'


def test_a_step_that_the_raising_wake_up_started_has_no_attempt() -> None:
    """Design 3.1: a wake-up comes before an attempt. The wake-up that starts `r.s1` raises, so `r.s1` cannot have begun."""
    case = _raising_root(run_step('r.s0'), StartStep('L1', work('r.s1')))
    assert result(case).works['r.s1'].attempts_max == 0
    refused = expect(case, Choices(picks={'quarantine_attempts:r.s1': '1'}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'quarantine_attempts:r.s1'


# --- the moment at which a child node ends (D16p, D18p) -------------------------------------------------------------


def _node_behind_a_child(child: Durable) -> Case:
    """`b` waits for the end of the child `c`; `x`, queued by the first wake-up, fails and ends the graph. When `c` ends before
    `x` runs, `b` has been queued and is cancelled; when `c` ends after it, `b` is skipped and has no task run."""
    nodes = (
        ChildNode('c', child, None),
        task_node('b', 'r.b', AllOf((Ref('c', True),))),
        task_node('x', 'r.x', None, declared('ERR_A')),
    )
    return case_of(graph('r', nodes, 'b', Ref('b', False), Ref('x', False)))


@pytest.mark.parametrize(
    'child',
    [
        pytest.param(durable('r.c', StartStepList('L1', (work('r.c.s0.m0'),), 'none')), id='open_steps'),
        pytest.param(durable('r.c', StartChild('L1', durable('r.c.s0', run_step('r.c.s0.s0')), 'CANCEL')), id='open_child'),
        pytest.param(durable('r.c', StartStep('L1', work('r.c.s0')), StopSteps(('L1',))), id='stopped_step'),
    ],
)
def test_a_child_does_not_wait_for_what_no_wait_of_its_body_used(child: Durable) -> None:
    """D16p, D18p: open steps are stopped at the return and open children follow their policy. The child ends in its first
    wake-up, before the attempt of `x`, so `b` was queued."""
    found = result(_node_behind_a_child(child)).works['r.b']
    assert (found.view, found.attempts_max) == (ViewCancelled('parent_ended'), 0)


@pytest.mark.parametrize(
    'child',
    [
        pytest.param(durable('r.c', run_step('r.c.s0')), id='step'),
        pytest.param(
            durable(
                'r.c',
                StartChild('L1', durable('r.c.s0', run_step('r.c.s0.s0')), 'KEEP_RUNNING'),
                WaitAll(('L1',)),
            ),
            id='kept_child_that_a_wait_used',
        ),
    ],
)
def test_a_child_ends_after_what_a_wait_of_its_body_used(child: Durable) -> None:
    """The child's wait needs an attempt that is queued after `x`. `x` fails first, so `b` never had a task run."""
    assert 'r.b' not in result(_node_behind_a_child(child)).works


# --- the claim order inside a window (C2, R5) ---------------------------------------------------------------------


def _began(*paths: str) -> Choices:
    """The begin order that the engine took: the first path began first."""
    return Choices(start_ranks={path: rank for rank, path in enumerate(paths)})


def _two_nodes_with_retries(task_of_a: PaletteTaskName) -> Case:
    """`a` completes on its third attempt. The third attempt of `b` fails, which ends the graph."""
    nodes = (
        TaskNode('a', work('r.a', task_of_a, declared('ERR_A'), declared('ERR_A'), OK), None, ()),
        TaskNode('b', work('r.b', 'gen_task_declared', declared('ERR_B')), None, ()),
    )
    return case_of(graph('r', nodes, 'a', Ref('a', False), Ref('b', False)))


@pytest.mark.parametrize(
    ('order', 'view', 'attempts'),
    [(('r.a', 'r.b'), ViewCompleted(), 3), (('r.b', 'r.a'), ViewCancelled('parent_ended'), 2)],
)
def test_the_retries_of_two_nodes_run_in_the_order_in_which_the_nodes_began(
    order: tuple[str, str], view: View, attempts: int
) -> None:
    """R5, C2: a retry is due its delay after the attempt before it, and the claim order is the due time. With one delay the
    node that began first keeps its lead: `a` completes when it began first, and loses its third attempt when `b` did."""
    found = result(_two_nodes_with_retries('gen_task_declared'), _began(*order)).works['r.a']
    assert (found.view, found.attempts_min, found.attempts_max) == (view, attempts, attempts)


def test_a_retry_with_a_longer_delay_runs_after_the_shorter_ones_of_its_pass() -> None:
    """R5, C2: the third attempt of the exponential task is due 2 s after its second, the third attempt of `b` 1 s after its
    second. `b` fails first, although `a` began first."""
    found = result(_two_nodes_with_retries('gen_task_exponential'), _began('r.a', 'r.b')).works['r.a']
    assert (found.view, found.attempts_max) == (ViewCancelled('parent_ended'), 2)


def second_step_of_a_child() -> Case:
    """C2: the due time decides the claim order. `t0` and the first step of the child `c` are queued first. The end of `t0` queues
    `t1`, and after it the end of the first step queues the second one. `t1` fails before the second step runs, so the graph
    ends while `c` is open."""
    child = durable('r.c', run_step('r.c.s0'), run_step('r.c.s1'))
    nodes = (
        task_node('t0', 'r.t0'),
        task_node('t1', 'r.t1', AllOf((Ref('t0', False),)), declared('ERR_A')),
        ChildNode('c', child, None),
    )
    return case_of(graph('r', nodes, 't1', Ref('t1', False), Ref('c', False)))


def test_a_step_of_a_child_takes_its_place_when_the_child_queues_it() -> None:
    assert result(second_step_of_a_child()).runs['r.c'].end == EndCancelled()


def step_queued_after_a_retry() -> Case:
    """R5, C2: the third attempts of `a` (2 s) and of the first step of `c` (1 s) are due before the pass begins. The step that `c`
    queues in that pass is due later, so `a` fails first and the graph ends while `c` is open."""
    child = durable('r.c', run_step('r.c.s0', 'gen_task_declared', declared('ERR_B')), run_step('r.c.s1'))
    nodes = (
        TaskNode('a', work('r.a', 'gen_task_exponential', declared('ERR_A')), None, ()),
        ChildNode('c', child, None),
    )
    return case_of(graph('r', nodes, 'a', Ref('a', False), Ref('c', False)))


def test_a_step_queued_after_a_retry_runs_after_the_older_retries_of_that_pass() -> None:
    found = result(step_queued_after_a_retry())
    assert found.works['r.a'].attempts_max == 3
    assert found.runs['r.c'].end == EndCancelled()


def child_graph_started_after_a_retry() -> Case:
    """R5, C2: the retries of `p` and `q` are due before the second pass begins. The end of `p` starts the child graph `c` in that
    pass, so its node `y` is due after the retry of `q`. `q` completes, then `y` fails and ends both graphs."""
    child = graph('r.c', (task_node('y', 'r.c.y', None, declared('ERR_B')),), 'y', Ref('y', False))
    nodes = (
        TaskNode('p', work('r.p', 'gen_task_declared', declared('ERR_A'), OK), None, ()),
        TaskNode('q', work('r.q', 'gen_task_declared', declared('ERR_A'), OK), None, ()),
        ChildNode('c', child, AllOf((Ref('p', False),))),
    )
    return case_of(graph('r', nodes, 'q', Ref('q', False), Ref('c', False)))


@pytest.mark.parametrize('order', [('r.p', 'r.q', 'r.c.y'), ('r.q', 'r.p', 'r.c.y')])
def test_the_nodes_of_a_child_graph_begin_in_the_pass_in_which_the_child_was_started(order: tuple[str, ...]) -> None:
    found = result(child_graph_started_after_a_retry(), _began(*order)).works['r.q']
    assert (found.view, found.attempts_max) == (ViewCompleted(), 2)


# --- the ending of a graph that its parent cancels (G4) -----------------------------------------------------------


def _graph_that_ends_with_two_attempts_of_b(path: str) -> Graph:
    """`a` fails its third attempt, which ends the graph before the third attempt of `b`."""
    nodes = (
        TaskNode('a', work(f'{path}.a', 'gen_task_declared', declared('ERR_A')), None, ()),
        TaskNode('b', work(f'{path}.b', 'gen_task_declared', declared('ERR_B'), declared('ERR_B'), OK), None, ()),
    )
    return graph(path, nodes, 'b', Ref('a', False), Ref('b', False))


def child_graph_that_its_parent_cancels() -> Case:
    """G4: `x` fails first and ends `r`, which cancels the open child graph `c` before any of its attempts."""
    nodes = (
        task_node('x', 'r.x', None, declared('ERR_C')),
        ChildNode('c', _graph_that_ends_with_two_attempts_of_b('r.c'), None),
    )
    return case_of(graph('r', nodes, 'x', Ref('x', False), Ref('c', True)))


def test_a_graph_that_its_parent_cancels_may_show_fewer_attempts_than_its_own_ending_leaves() -> None:
    """The cancel may come before any attempt of `c`, so zero attempts of `b` are allowed. A graph that ends by itself has no such
    cancel: its ending leaves the two attempts that ran."""
    cancelled = child_graph_that_its_parent_cancels()
    found = result(cancelled, Choices(picks={'ending_attempts:r.c.b': '0'})).works['r.c.b']
    assert (found.view, found.attempts_max) == (ViewCancelled('parent_ended'), 0)
    alone = case_of(_graph_that_ends_with_two_attempts_of_b('r'))
    refused = expect(alone, Choices(picks={'ending_attempts:r.b': '0'}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'ending_attempts:r.b'


def test_a_node_of_an_earlier_wake_up_runs_before_a_node_of_a_later_one_whatever_the_engine_did() -> None:
    """C2: the due time decides the claim order. The first wake-up queues `n3`; the end of `n2` queues `n4`, which fails and ends
    the graph. So `n3` has completed by then. An engine that began `n4` and never `n3` broke the order: the model does not
    follow it, and the checker reports the cancelled `n3`."""
    nodes = (
        task_node('n2', 'r.n2'),
        TaskNode('n3', work('r.n3', 'gen_task_slow'), None, ()),
        task_node('n4', 'r.n4', AnyOf((Ref('n2', False), Ref('n3', True))), declared('ERR_A')),
    )
    case = case_of(graph('r', nodes, 'n4', Ref('n4', False)))
    found = result(case, _began('r.n2', 'r.n4'))
    assert found.works['r.n3'].view == ViewCompleted()
    assert found.works['r.n4'].view == ViewDeclared('ERR_A')
