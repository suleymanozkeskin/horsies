"""Package 2 checks: the reference model (design section 8, row 2).

Golden cases: each expected result below is derived by hand from the promise it cites, then compared with the model. The
reasoning is written beside the case. The model is never the source of an expected value.

Promise ids: D = `R/promises-planned.md` durable, G = graph additions, R = shared run, S/G/W = `R/promises-released.md`.
"""

from __future__ import annotations

import dataclasses

import ast
import pathlib
import typing
from typing import Final

from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    Fault,
    AllOf,
    AnyOf,
    ArrivalMember,
    Case,
    Runtime,
    ChildNode,
    Durable,
    Event,
    Graph,
    GraphEnd,
    Node,
    OnFail,
    OnFailContinue,
    OnFailReturnErr,
    OnFailReturnOutcome,
    OutcomeOf,
    PaletteTaskName,
    PendingMember,
    Ref,
    ReturnErr,
    ReturnOk,
    Run,
    RunChild,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    ScriptRaises,
    SendSignal,
    SignalNameText,
    SignalWaitNode,
    Sleep,
    SleepNode,
    StartChild,
    StartStep,
    StartStepList,
    Stmt,
    StopSteps,
    TaskNode,
    WaitAll,
    WaitAllList,
    WaitFirst,
    Work,
    Behaviour,
)
from tests.e2e.generated.generate import generate
from tests.e2e.generated.model import (
    CASE_MODES,
    CRASHED_ITS_CHILD_PROCESS,
    LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
    LOST_WITH_SHARED_CHILD_PROCESS,
    LOST_WITH_WORKER,
    NO_CHOICES,
    TIME_REACHED,
    Choices,
    ChoiceRefused,
    EndCompleted,
    EndFailed,
    EndCancelled,
    EndedSetChoice,
    Expectation,
    OrderChoice,
    PickChoice,
    ViewCancelled,
    ViewCompleted,
    ViewDeclared,
    ViewEndJoinNotMet,
    ViewOutcomeReturned,
    ViewSystem,
    end_json,
    expect,
    loss_code_of_crash_point,
    view_json,
)
from tests.e2e.generated.palette_spec import CRASH_POINTS
from tests.e2e.generated.validate import validate

GENERATED_DIR: Final[pathlib.Path] = pathlib.Path(__file__).parent
CASE_SEEDS_FOR_TOTALITY: Final[int] = 10_000
ZERO_SEED: Final[str] = '0' * 16


# --- builders ---------------------------------------------------------------------------------------------------

OK: Final[Behaviour] = ScriptOk()
RAISES: Final[Behaviour] = ScriptRaises()
CONTINUE: Final[OnFail] = OnFailContinue()


def declared(code: str) -> Behaviour:
    return ScriptDeclaredError(code)


def work(path: str, task: PaletteTaskName = 'gen_task_none', *script: Behaviour) -> Work:
    return Work(path, task, script or (OK,))


def durable(path: str, *body: Stmt, ending: ReturnOk | ReturnErr | None = None) -> Durable:
    return Durable(path, 1, tuple(body), ending or ReturnOk())


def case_of(program: Run, *events: Event) -> Case:
    case = Case(GEN_VERSION, ZERO_SEED, 'test_runtime', 'isolated', program, tuple(events), ())
    assert validate(case) == (), validate(case)
    return case


def signal(window: int, path: str, name: SignalNameText, payload: str, key: str | None = None, dedup: str | None = None) -> Event:
    return Event(window, SendSignal(path, name, payload, key, dedup))


def result(case: Case, choices: Choices = NO_CHOICES) -> Expectation:
    found = expect(case, choices)
    assert isinstance(found, Expectation), found
    return found


def completed_value(found: Expectation, path: str) -> object:
    end = found.runs[path].end
    assert isinstance(end, EndCompleted), end
    return end.value


def entries(found: Expectation, path: str = 'r') -> list[dict[str, object]]:
    value = completed_value(found, path)
    assert isinstance(value, dict)
    return typing.cast('list[dict[str, object]]', value['entries'])


COMPLETED_VIEW: Final[dict[str, object]] = {'class': 'completed'}


def run_step(path: str, task: PaletteTaskName = 'gen_task_none', *script: Behaviour, on_fail: OnFail = CONTINUE) -> RunStep:
    return RunStep('queued', work(path, task, *script), on_fail)


# --- steps, retries (design 1.2; D03, D05, D35, D36) ------------------------------------------------------------


def test_g01_one_step_completes_the_run() -> None:
    """D03, D36: the step runs once and ends Completed; the body returns Ok, so the run ends COMPLETED."""
    found = result(case_of(durable('r', run_step('r.s0'))))
    assert entries(found) == [{'i': 0, 's': 'run_step', 'view': COMPLETED_VIEW}]
    assert found.runs['r'].end_window == 0
    assert found.works['r.s0'].effect == 'required'
    assert (found.works['r.s0'].attempts_min, found.works['r.s0'].attempts_max) == (1, 1)
    assert found.works['r.s0'].effect_key == ('queued', 'r.s0')


def test_g02_without_retry_the_first_declared_error_ends_the_step() -> None:
    """Design 1.2 `gen_task_none`: no retry. The step ends Failed(ERR_A); `Continue` keeps the run going (R48)."""
    found = result(case_of(durable('r', run_step('r.s0', 'gen_task_none', declared('ERR_A')))))
    assert entries(found) == [{'i': 0, 's': 'run_step', 'view': {'class': 'declared_error', 'code': 'ERR_A'}}]
    assert found.works['r.s0'].effect == 'absent'
    assert found.works['r.s0'].attempts_max == 1


def test_g03_a_declared_error_is_retried_and_the_second_attempt_applies_the_effect() -> None:
    """Retry policy: fixed, 3 attempts, on the declared error. Attempt 1 fails, attempt 2 (script entry 2) succeeds."""
    found = result(case_of(durable('r', run_step('r.s0', 'gen_task_declared', declared('ERR_A'), OK))))
    assert entries(found)[0] == {'i': 0, 's': 'run_step', 'view': COMPLETED_VIEW}
    assert (found.works['r.s0'].attempts_min, found.works['r.s0'].attempts_max) == (2, 2)
    assert found.works['r.s0'].effect == 'required'
    assert found.runs['r'].end_window == 0  # a fast retry stays inside the window


def test_g04_exhausted_retries_and_return_err_fail_the_run_with_the_declared_error() -> None:
    """3 attempts, all declared errors: the step ends Failed(ERR_B). `OnFailReturnErr(ERR_C)` makes the body return Err(ERR_C):
    the run ends FAILED with that error (D36)."""
    script = (declared('ERR_B'), declared('ERR_B'), declared('ERR_B'))
    step = run_step('r.s0', 'gen_task_declared', *script, on_fail=OnFailReturnErr('ERR_C'))
    found = result(case_of(durable('r', step)))
    assert found.runs['r'].end == EndFailed(ViewDeclared('ERR_C'))
    assert found.works['r.s0'].attempts_max == 3
    assert found.works['r.s0'].view == ViewDeclared('ERR_B')


def test_g05_a_raise_is_not_a_declared_error_and_is_not_retried() -> None:
    """D35: a step that raises gives the function Failed(UNHANDLED_EXCEPTION). `gen_task_loss` retries only a lost worker."""
    found = result(case_of(durable('r', run_step('r.s0', 'gen_task_loss', RAISES))))
    assert entries(found)[0]['view'] == {'class': 'system_failure', 'code': 'UNHANDLED_EXCEPTION'}
    assert found.works['r.s0'].attempts_max == 1


def test_g06_a_lost_attempt_is_retried_when_the_policy_lists_the_loss() -> None:
    """D05: a running task is retried when `retry_for` lists the loss. Attempt 1 is lost (a fault), attempt 2 succeeds."""
    case = case_of(durable('r', run_step('r.s0', 'gen_task_loss', OK)))
    found = result(case, Choices(lost_attempts={'r.s0': {1: LOST_WITH_WORKER}}))
    assert entries(found)[0]['view'] == COMPLETED_VIEW
    assert (found.works['r.s0'].attempts_min, found.works['r.s0'].attempts_max) == (2, 2)
    assert found.works['r.s0'].effect == 'required'


def _lost_before_end(case: Case) -> Case:
    """The case with the fault that loses a queued attempt after its body (design 3.5, `BEFORE_END_COMMIT`): the model reads the
    effect of a lost attempt from the faults of the case (`loss_may_follow_body`)."""
    return dataclasses.replace(case, faults=(Fault(0, 'BEFORE_END_COMMIT'),))


def test_g07_a_lost_attempt_without_a_retry_ends_the_step_and_a_returned_outcome_fails_the_run() -> None:
    """D05: otherwise the step ends Failed(worker lost). `OnFailReturnOutcome` returns that outcome: the run ends FAILED."""
    case = _lost_before_end(case_of(durable('r', run_step('r.s0', 'gen_task_none', OK, on_fail=OnFailReturnOutcome()))))
    found = result(case, Choices(lost_attempts={'r.s0': {1: LOST_WITH_WORKER}}))
    lost = ViewSystem(LOST_WITH_WORKER)
    assert found.works['r.s0'].view == lost
    assert found.works['r.s0'].effect == 'possible'  # the body of the lost attempt may have applied it (g52)
    assert found.runs['r'].end == EndFailed(ViewOutcomeReturned(lost))


def test_g08_a_retry_delay_of_one_unit_moves_the_end_to_the_next_window() -> None:
    """D22 (a timer made in window w fires in window w + k): `gen_task_slow` waits 1 unit between attempts. Attempt 1 fails in
    window 0, attempt 2 succeeds in window 1; the run ends in window 1."""
    found = result(case_of(durable('r', run_step('r.s0', 'gen_task_slow', declared('ERR_A'), OK))))
    assert found.runs['r'].end_window == 1
    assert found.works['r.s0'].attempts_max == 2
    assert entries(found)[0]['view'] == COMPLETED_VIEW


def test_g09_sleep_fires_in_the_window_that_is_k_units_later() -> None:
    """D21, D22: `Sleep(2)` made in window 0 fires in window 2; the next statement runs there."""
    found = result(case_of(durable('r', Sleep(2), run_step('r.s1'))))
    assert found.runs['r'].end_window == 2


# --- children (R48, D18, R32) -----------------------------------------------------------------------------------


def test_g10_a_child_that_completes_is_read_as_completed_by_its_parent() -> None:
    """R48: a child's end is a value in the parent. The child runs in the window it was started."""
    found = result(case_of(durable('r', RunChild(durable('r.s0', run_step('r.s0.s0')), CONTINUE))))
    assert entries(found)[0] == {'i': 0, 's': 'run_child', 'view': COMPLETED_VIEW}
    assert found.runs['r.s0'].started_window == 0
    assert isinstance(found.runs['r.s0'].end, EndCompleted)


def test_g11_a_failed_child_is_a_value_and_the_parent_goes_on() -> None:
    """R48: the child returns Err(ERR_C); the parent reads Failed(ERR_C) and, with `Continue`, completes."""
    child = durable('r.s0', ending=ReturnErr('ERR_C'))
    found = result(case_of(durable('r', RunChild(child, CONTINUE))))
    assert entries(found)[0]['view'] == {'class': 'declared_error', 'code': 'ERR_C'}
    assert found.runs['r.s0'].end == EndFailed(ViewDeclared('ERR_C'))
    assert isinstance(found.runs['r'].end, EndCompleted)


def test_g12_a_returned_outcome_passes_through_two_levels() -> None:
    """D36 and the catalog end `FAILED_OUTCOME_RETURNED`: the child's step raises and the child returns that outcome; the
    parent returns the child's outcome in turn. Each level wraps the cause."""
    inner = ViewSystem('UNHANDLED_EXCEPTION')
    child = durable('r.s0', run_step('r.s0.s0', 'gen_task_none', RAISES, on_fail=OnFailReturnOutcome()))
    found = result(case_of(durable('r', RunChild(child, OnFailReturnOutcome()))))
    assert found.runs['r.s0'].end == EndFailed(ViewOutcomeReturned(inner))
    assert found.runs['r'].end == EndFailed(ViewOutcomeReturned(ViewOutcomeReturned(inner)))


def test_g13_a_cancel_child_still_open_when_the_parent_returns_is_cancelled() -> None:
    """D18, R32: `CANCEL` children are cancelled when the parent ends. The child sleeps 3 units, so it is open. It was
    started in the window of the cancel, so it may never have run (`possible`)."""
    child = durable('r.s0', Sleep(3))
    found = result(case_of(durable('r', StartChild('L1', child, 'CANCEL'))))
    assert found.runs['r.s0'].end == EndCancelled()
    assert found.runs['r.s0'].end_window == 0
    assert found.runs['r.s0'].possible is True


def test_g14_a_kept_child_runs_on_after_the_parent_ends() -> None:
    """D18, R32: `LET_CHILD_FINISH` (`KEEP_RUNNING`) children are not cancelled. The child completes in window 2."""
    child = durable('r.s0', Sleep(2))
    found = result(case_of(durable('r', StartChild('L1', child, 'KEEP_RUNNING'))))
    assert found.runs['r'].end_window == 0
    assert isinstance(found.runs['r.s0'].end, EndCompleted)
    assert found.runs['r.s0'].end_window == 2


def test_g15_a_waited_child_is_not_cancelled() -> None:
    """D13, D18: `WaitAll` on the child handle waits for its end; the parent resumes in window 2 and reads Completed."""
    child = durable('r.s0', Sleep(2))
    found = result(case_of(durable('r', StartChild('L1', child, 'CANCEL'), WaitAll(('L1',)))))
    assert found.runs['r'].end_window == 2
    assert entries(found)[0] == {'i': 1, 's': 'wait_all', 'views': [COMPLETED_VIEW]}
    assert isinstance(found.runs['r.s0'].end, EndCompleted)


def test_g16_stopping_a_step_that_has_ended_changes_nothing() -> None:
    """W3 (a cancel after completion is a no-op): the step ended in window 0; the stop in window 1 reads it as Completed."""
    body = (StartStep('L1', work('r.s0')), Sleep(1), StopSteps(('L1',)))
    found = result(case_of(durable('r', *body)))
    assert entries(found)[1] == {'i': 2, 's': 'stop', 'views': [COMPLETED_VIEW]}
    assert found.works['r.s0'].effect == 'required'


def test_g17_stopping_a_step_that_has_a_retry_waiting_cancels_it() -> None:
    """D16: an open step is cancelled. The slow task fails in window 0 and would retry in window 1; the stop in window 0
    comes first. Attempt 1 may or may not have run (same window as the stop): 0 to 1 attempts; no effect."""
    body = (StartStep('L1', work('r.s0', 'gen_task_slow', declared('ERR_A'), OK)), StopSteps(('L1',)))
    found = result(case_of(durable('r', *body)))
    assert entries(found)[0]['views'] == [{'class': 'cancelled', 'cause': 'stopped'}]
    assert (found.works['r.s0'].attempts_min, found.works['r.s0'].attempts_max) == (0, 1)
    assert found.works['r.s0'].effect == 'absent'


def test_g18_a_stop_in_the_window_of_the_end_is_a_pick_point() -> None:
    """No promise orders a stop and an end in one window: the model offers both (design 2.4). `natural` keeps the step and
    its effect; `cancelled` leaves the effect possible, with 0 to 1 attempts."""
    body = (StartStep('L1', work('r.s0')), StopSteps(('L1',)))
    case = case_of(durable('r', *body))
    natural = result(case, Choices(picks={'cancel_race:r.s0': 'natural'}))
    assert entries(natural)[0]['views'] == [COMPLETED_VIEW]
    assert natural.works['r.s0'].effect == 'required'
    cancelled = result(case, Choices(picks={'cancel_race:r.s0': 'cancelled'}))
    assert entries(cancelled)[0]['views'] == [{'class': 'cancelled', 'cause': 'stopped'}]
    assert cancelled.works['r.s0'].effect == 'possible'
    assert (cancelled.works['r.s0'].attempts_min, cancelled.works['r.s0'].attempts_max) == (0, 1)
    unpicked = result(case)
    both = frozenset({'natural', 'cancelled'})
    assert unpicked.choice_points == (PickChoice('cancel_race:r.s0', both, 'cancelled', True),)
    assert cancelled.choice_points == (PickChoice('cancel_race:r.s0', both, 'cancelled', False),)


# --- waits and timers (D13, D24, G04) ---------------------------------------------------------------------------


def test_g19_a_wait_first_returns_the_member_when_it_ends_before_the_timeout() -> None:
    """D13: the first member that ends answers the wait. The slow step ends in window 1; `until` is 3 units."""
    body = (StartStep('L1', work('r.s0', 'gen_task_slow', declared('ERR_A'), OK)), WaitFirst((PendingMember('L1'),), 3))
    found = result(case_of(durable('r', *body)))
    assert entries(found)[0] == {'i': 1, 's': 'wait_first', 'winner': 'L1', 'view': COMPLETED_VIEW}
    assert found.runs['r'].end_window == 1


def test_g20_a_wait_first_with_no_signal_ends_by_its_timeout() -> None:
    """D24 and `until`: nothing arrives, so the wait ends in window 0 + 2 with the time-reached answer."""
    found = result(case_of(durable('r', WaitFirst((ArrivalMember('L1', 'GenNote', None),), 2))))
    assert entries(found)[0] == {'i': 0, 's': 'wait_first', 'winner': TIME_REACHED}
    assert found.runs['r'].end_window == 2


def test_g21_a_signal_sent_while_the_wait_is_open_is_delivered_and_answers_it() -> None:
    """R14: a send that finds a waiting run resolves it (Delivered). The send in window 1 beats the timeout of window 3."""
    case = case_of(durable('r', WaitFirst((ArrivalMember('L1', 'GenNote', None),), 3)), signal(1, 'r', 'GenNote', 'p0'))
    found = result(case)
    assert entries(found)[0] == {'i': 0, 's': 'wait_first', 'winner': 'L1', 'signal': 'GenNote', 'payload': 'p0'}
    assert found.runs['r'].end_window == 1
    assert [(f.outcome, f.consumed_by) for f in found.signals['r']] == [('delivered', 'L1')]
    assert found.left_buffered == {}


def test_g22_an_earlier_signal_is_buffered_and_used_first() -> None:
    """D24: a signal that came earlier is used first. It arrives in window 0 while the run sleeps (Buffered); the wait opens
    in window 1 and takes it at once."""
    body = (Sleep(1), WaitFirst((ArrivalMember('L1', 'GenNote', None),), 2))
    found = result(case_of(durable('r', *body), signal(0, 'r', 'GenNote', 'p0')))
    assert entries(found)[1] == {'i': 1, 's': 'wait_first', 'winner': 'L1', 'signal': 'GenNote', 'payload': 'p0'}
    assert [(f.outcome, f.consumed_by) for f in found.signals['r']] == [('buffered', 'L1')]
    assert found.runs['r'].end_window == 1


def test_g23_a_repeated_dedup_key_is_a_duplicate() -> None:
    """R14: a send with a dedup key that was accepted before, with the same payload, gives Duplicate (another payload gives a
    conflict: g56). The first is buffered and never consumed."""
    events = (signal(0, 'r', 'GenNote', 'p0', dedup='d'), signal(1, 'r', 'GenNote', 'p0', dedup='d'))
    found = result(case_of(durable('r', Sleep(3)), *events))
    assert [f.outcome for f in found.signals['r']] == ['buffered', 'duplicate']
    assert found.left_buffered == {'r': (0,)}


def test_g24_a_full_buffer_refuses_the_next_signal() -> None:
    """R13, R14: `GenTight` holds 1 signal per run (design 1.2). The second send gives BufferFull."""
    events = (signal(0, 'r', 'GenTight', 'p0'), signal(1, 'r', 'GenTight', 'p1'))
    found = result(case_of(durable('r', Sleep(3)), *events))
    assert [f.outcome for f in found.signals['r']] == ['buffered', 'buffer_full']
    assert found.left_buffered == {'r': (0,)}


def test_g25_a_signal_to_an_ended_run_is_refused() -> None:
    """R14: a send to a run that has ended gives RunEnded. The run ends in window 0; the send is in window 1."""
    found = result(case_of(durable('r'), signal(1, 'r', 'GenNote', 'p0')))
    assert [f.outcome for f in found.signals['r']] == ['run_ended']


def test_g55_a_known_dedup_key_gives_duplicate_even_after_the_run_ended() -> None:
    """R14 (a dedup key that was accepted gives Duplicate): the run ends in window 0, the same send comes again in window 1.
    The engine answers `duplicate` for the known key (landing seed 125); the model lists `Q-DUPLICATE-AFTER-RUN-END`."""
    send = dict(dedup='d', key=None)
    found = result(case_of(durable('r'), signal(0, 'r', 'GenNote', 'p0', **send), signal(1, 'r', 'GenNote', 'p0', **send)))
    assert [f.outcome for f in found.signals['r']] == ['buffered', 'duplicate']
    assert 'Q-DUPLICATE-AFTER-RUN-END' in found.assumptions
    fresh = result(case_of(durable('r'), signal(1, 'r', 'GenNote', 'p0', dedup='d')))
    assert [f.outcome for f in fresh.signals['r']] == ['run_ended']


def test_g26_a_signal_with_another_match_key_stays_buffered() -> None:
    """R15 (FIFO per name and match key), catalog SIG-01: the wait wants key k1; the send carries k2, so the wait ends by its
    timeout and the signal is left at the end."""
    case = case_of(
        durable('r', WaitFirst((ArrivalMember('L1', 'GenNote', 'k1'),), 2)), signal(1, 'r', 'GenNote', 'p0', key='k2')
    )
    found = result(case)
    assert entries(found)[0]['winner'] == TIME_REACHED
    assert [(f.outcome, f.consumed_by) for f in found.signals['r']] == [('buffered', None)]
    assert found.left_buffered == {'r': (0,)}


def test_g27_a_signal_and_a_timeout_in_one_window_are_a_pick_point_with_one_outcome() -> None:
    """G04: a signal and a timeout at the same moment give exactly one outcome. The wait opens in window 0 with `until` 2;
    the send is in window 2. Both are allowed; a timeout first turns the delivery into a buffered signal."""
    case = case_of(durable('r', WaitFirst((ArrivalMember('L1', 'GenNote', None),), 2)), signal(2, 'r', 'GenNote', 'p0'))
    key = 'wait_first:r:0'
    by_signal = result(case, Choices(picks={key: 'L1'}))
    assert entries(by_signal)[0]['winner'] == 'L1'
    assert [f.outcome for f in by_signal.signals['r']] == ['delivered']
    by_timer = result(case, Choices(picks={key: TIME_REACHED}))
    assert entries(by_timer)[0] == {'i': 0, 's': 'wait_first', 'winner': TIME_REACHED}
    assert [(f.outcome, f.consumed_by) for f in by_timer.signals['r']] == [('buffered', None)]
    assert by_timer.left_buffered == {'r': (0,)}
    assert by_signal.choice_points[0] == PickChoice(key, frozenset({'L1', TIME_REACHED}), 'L1', False)


def test_g28_two_members_ready_in_one_window_are_a_pick_point() -> None:
    """Design 2.4: two members ready in the same window: the engine's pick is allowed either way, and the model follows it."""
    body = (
        StartStep('L1', work('r.s0')),
        StartStep('L2', work('r.s1')),
        WaitFirst((PendingMember('L1'), PendingMember('L2')), 2),
    )
    case = case_of(durable('r', *body))
    picks = {'wait_first:r:2': 'L2', 'cancel_race:r.s0': 'natural'}
    found = result(case, Choices(picks=picks))
    assert entries(found)[0] == {'i': 2, 's': 'wait_first', 'winner': 'L2', 'view': COMPLETED_VIEW}
    keys = [p.key for p in found.choice_points]
    assert 'wait_first:r:2' in keys
    first = next(p for p in found.choice_points if p.key == 'wait_first:r:2')
    assert isinstance(first, PickChoice) and first.allowed == frozenset({'L1', 'L2'})


def test_g29_a_list_of_steps_returns_its_outcomes_in_input_order() -> None:
    """D17: outcomes return in input order, whatever each member did. Members: ok, declared error, raise."""
    works = (work('r.s0.m0', 'gen_task_fanout'), work('r.s0.m1', 'gen_task_fanout', declared('ERR_B')), work('r.s0.m2', 'gen_task_fanout', RAISES))
    body = (StartStepList('L1', works, 'per_creating_run'), WaitAllList('L1'))
    found = result(case_of(durable('r', *body)))
    assert entries(found)[0] == {
        'i': 1,
        's': 'wait_all_list',
        'views': [
            COMPLETED_VIEW,
            {'class': 'declared_error', 'code': 'ERR_B'},
            {'class': 'system_failure', 'code': 'UNHANDLED_EXCEPTION'},
        ],
    }
    assert found.effects_required() == {('queued', 'r.s0.m0')}


def test_g30_a_cancel_in_the_window_of_a_child_end_is_a_pick_point() -> None:
    """D18 and design 2.4: the parent ends in window 0 and the child ends in window 0 too. No promise orders them: the child
    ends COMPLETED or CANCELLED. A cancelled child may not have run at all (`possible`)."""
    child = durable('r.s0', run_step('r.s0.s0'))
    case = case_of(durable('r', StartChild('L1', child, 'CANCEL')))
    natural = result(case, Choices(picks={'cancel_race:r.s0': 'natural'}))
    assert isinstance(natural.runs['r.s0'].end, EndCompleted)
    assert natural.runs['r.s0'].possible is False
    assert natural.works['r.s0.s0'].effect == 'required'
    cancelled = result(case, Choices(picks={'cancel_race:r.s0': 'cancelled', 'cancel_race:r.s0.s0': 'cancelled'}))
    assert cancelled.runs['r.s0'].end == EndCancelled()
    assert cancelled.runs['r.s0'].possible is True
    assert cancelled.works['r.s0.s0'].effect == 'possible'
    assert cancelled.works['r.s0.s0'].view == ViewCancelled('parent_ended')


# --- graphs (G1, G2, G3, G11 changed, W2, G01, G03, G05) --------------------------------------------------------


def task_node(
    node_id: str, path: str, waits_for: AllOf | AnyOf | None = None, *script: Behaviour, bind: tuple[OutcomeOf, ...] = ()
) -> TaskNode:
    return TaskNode(node_id, work(path, 'gen_task_none', *script), waits_for, bind)


def graph(path: str, nodes: tuple[Node, ...], output: str, *end_refs: Ref) -> Graph:
    return Graph(path, nodes, GraphEnd(output, AllOf(tuple(end_refs))))


def test_g31_a_graph_runs_its_nodes_in_dependency_order_and_completes_with_the_output() -> None:
    """G1: a node starts after its dependency completes. Both nodes complete; the end join holds; the value is the output's."""
    nodes = (task_node('a', 'r.a'), task_node('b', 'r.b', AllOf((Ref('a', False),))))
    found = result(case_of(graph('r', nodes, 'b', Ref('b', False))))
    assert completed_value(found, 'r') == {'path': 'r.b'}
    assert found.runs['r'].end_window == 0
    assert set(found.works) == {'r.a', 'r.b'}


def test_g32_a_failed_dependency_skips_the_node_and_the_end_join_is_not_met() -> None:
    """G2: a failed dependency skips its dependents. G11 (changed): an unmet end join ends the graph `EndJoinNotMet`. The
    skipped node makes no run."""
    nodes = (task_node('a', 'r.a', None, declared('ERR_A')), task_node('b', 'r.b', AllOf((Ref('a', False),))))
    found = result(case_of(graph('r', nodes, 'b', Ref('b', False))))
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())
    assert set(found.works) == {'r.a'}


def test_g33_an_ended_reference_lets_a_node_run_after_a_failure_and_reads_the_outcome() -> None:
    """G3, G13 (`AllowFailed`): `a.ended` is satisfied by a failure; the node runs and its bound outcome is the failure."""
    nodes = (
        task_node('a', 'r.a', None, declared('ERR_A')),
        task_node('c', 'r.c', AllOf((Ref('a', True),)), bind=(OutcomeOf('a'),)),
    )
    found = result(case_of(graph('r', nodes, 'c', Ref('c', False))))
    assert completed_value(found, 'r') == {'path': 'r.c'}
    assert found.node_inputs['r.c'] == (
        {'bound': 'outcome', 'node': 'a', 'view': {'class': 'declared_error', 'code': 'ERR_A'}},
    )


def test_g34_a_node_behind_an_any_of_join_reads_a_member_that_has_not_ended_as_not_ended() -> None:
    """G1 (`any` waits for one COMPLETED), catalog `x:any_of_not_ended_member`: `n` starts when `a` completes in window 0;
    the sleep node `s` ends in window 2, so `n` reads it as `NodeNotEnded`. The graph ends when `s` has ended: window 2."""
    nodes = (
        task_node('a', 'r.a'),
        SleepNode('s', 2, None),
        task_node('n', 'r.n', AnyOf((Ref('a', False), Ref('s', False))), bind=(OutcomeOf('s'),)),
    )
    found = result(case_of(graph('r', nodes, 'n', Ref('n', False))))
    assert found.node_inputs['r.n'] == ({'bound': 'outcome', 'node': 's', 'view': {'class': 'node_not_ended'}},)
    assert found.runs['r'].end_window == 2
    assert found.choice_points == ()


def test_g35_a_sleep_node_holds_the_graph_until_it_ends() -> None:
    """G01: a sleep node of 3 units ends in window 3; the graph ends only when every node has ended (G4)."""
    nodes = (task_node('a', 'r.a'), SleepNode('z', 3, None))
    found = result(case_of(graph('r', nodes, 'a', Ref('a', False), Ref('z', True))))
    assert found.runs['r'].end_window == 3
    assert completed_value(found, 'r') == {'path': 'r.a'}


def test_g36_a_signal_wait_node_that_times_out_fails_and_an_ended_reference_goes_on() -> None:
    """G03, G05: no signal arrives; the node fails SIGNAL_WAIT_TIMED_OUT in window 2; `sig.ended` lets `t` run."""
    nodes = (
        SignalWaitNode('sig', 'GenNote', None, 2, None),
        task_node('t', 'r.t', AllOf((Ref('sig', True),)), bind=(OutcomeOf('sig'),)),
    )
    found = result(case_of(graph('r', nodes, 't', Ref('t', False))))
    assert found.runs['r'].end_window == 2
    assert found.node_inputs['r.t'] == (
        {'bound': 'outcome', 'node': 'sig', 'view': {'class': 'system_failure', 'code': 'SIGNAL_WAIT_TIMED_OUT'}},
    )


def test_g37_a_signal_wait_node_succeeds_with_the_payload() -> None:
    """G03: the signal arrives in window 1, before the timeout of window 2... node ready in window 0 with `until` 3. The value is
    the payload, and the graph, whose output is the node, completes with it (R14 Delivered)."""
    nodes = (SignalWaitNode('sig', 'GenNote', None, 3, None),)
    found = result(case_of(graph('r', nodes, 'sig', Ref('sig', False)), signal(1, 'r', 'GenNote', 'p0')))
    assert completed_value(found, 'r') == 'p0'
    assert found.runs['r'].end_window == 1
    assert [(f.outcome, f.consumed_by) for f in found.signals['r']] == [('delivered', 'sig')]


def test_g38_a_child_node_that_fails_fails_its_node_and_the_end_join() -> None:
    """W2: a child's failure reaches the node typed (here the declared error ERR_A). The end join needs the node: EndJoinNotMet."""
    child = durable('r.c', ending=ReturnErr('ERR_A'))
    nodes = (ChildNode('c', child, None),)
    found = result(case_of(graph('r', nodes, 'c', Ref('c', False))))
    assert found.runs['r.c'].end == EndFailed(ViewDeclared('ERR_A'))
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())


def test_g39_a_graph_inside_a_durable_run_ends_typed_in_its_parent() -> None:
    """G07, W2, compose_end `durable>graph`: the graph fails EndJoinNotMet; the parent reads that typed value."""
    nodes = (task_node('a', 'r.s0.a', None, declared('ERR_A')),)
    child = graph('r.s0', nodes, 'a', Ref('a', False))
    found = result(case_of(durable('r', RunChild(child, CONTINUE))))
    assert entries(found)[0]['view'] == {'class': 'end_join_not_met'}


def test_g40_an_any_of_start_with_a_same_window_member_is_a_set_pick() -> None:
    """Design 2.4: `n` waits for AnyOf(a, b); both complete in window 0 in some order, so the set of nodes that had ended when
    `n` started is `{a}`, `{b}` or `{a, b}` (a member that ended in the same window may or may not count). Each is allowed."""
    nodes = (
        task_node('a', 'r.a'),
        task_node('b', 'r.b'),
        task_node('n', 'r.n', AnyOf((Ref('a', False), Ref('b', False))), bind=(OutcomeOf('b'),)),
    )
    case = case_of(graph('r', nodes, 'n', Ref('n', False)))
    key = 'ended_set:r:n'
    only_a = result(case, Choices(ended_sets={key: frozenset({'a'})}))
    assert only_a.node_inputs['r.n'] == ({'bound': 'outcome', 'node': 'b', 'view': {'class': 'node_not_ended'}},)
    both = result(case, Choices(ended_sets={key: frozenset({'a', 'b'})}))
    assert both.node_inputs['r.n'] == ({'bound': 'outcome', 'node': 'b', 'view': COMPLETED_VIEW},)
    choice = next(c for c in both.choice_points if isinstance(c, EndedSetChoice))
    assert choice.allows(frozenset({'a'})) and choice.allows(frozenset({'b'})) and choice.allows(frozenset({'a', 'b'}))
    assert not choice.allows(frozenset())


# --- the graph ending (G4, G9; core test `graph::ending_drains_before_failed`) ---------------------------------------


def _ranked(*paths: str) -> Choices:
    """The start order that the engine took: the first path started first."""
    return Choices(start_ranks={path: index for index, path in enumerate(paths)})


def _two_roots() -> Case:
    """Roots `x` (fails ERR_A) and `y` (completes) are ready at once. The end join needs both: `x` failing decides it."""
    nodes = (task_node('x', 'r.x', None, declared('ERR_A')), task_node('y', 'r.y'))
    return case_of(graph('r', nodes, 'y', Ref('x', False), Ref('y', False)))


def test_g42_a_node_queued_but_not_begun_when_the_end_join_is_decided_is_cancelled_and_never_runs() -> None:
    """G4: the end join cannot hold once `x` has failed; the graph enters its ending. `y` was queued after `x` and had not
    begun: no attempt starts after the decision, so `y` ends cancelled with 0 attempts and applies no effect."""
    found = result(_two_roots(), _ranked('r.x'))
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())
    assert found.works['r.y'].view == ViewCancelled('parent_ended')
    assert (found.works['r.y'].attempts_min, found.works['r.y'].attempts_max) == (0, 0)
    assert found.works['r.y'].effect == 'absent'
    assert found.works['r.x'].view == ViewDeclared('ERR_A')


def test_g43_the_other_start_order_runs_both_nodes_and_gives_the_same_end() -> None:
    """Sibling start order is a pick: with `y` first, `y` completes and applies its effect before `x` fails. Both orders
    conform; the end of the run is the same; the pick is recorded as an order choice."""
    found = result(_two_roots(), _ranked('r.y', 'r.x'))
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())
    assert found.works['r.y'].view == ViewCompleted()
    assert found.works['r.y'].effect == 'required'
    order = next(c for c in found.choice_points if isinstance(c, OrderChoice))
    assert (order.members, order.taken, order.defaulted) == (('x', 'y'), ('y', 'x'), False)


def test_g44_nodes_without_a_rank_follow_the_ranked_ones_in_node_order() -> None:
    """A node that never started has no rank. With no rank at all the order is node order and the choice says so."""
    found = result(_two_roots())
    order = next(c for c in found.choice_points if isinstance(c, OrderChoice))
    assert (order.taken, order.defaulted) == (('x', 'y'), True)
    assert found.works['r.y'].view == ViewCancelled('parent_ended')


def test_g45_a_retry_that_is_due_after_the_decision_never_starts() -> None:
    """G4: `z` fails ERR_A on attempt 1 and its policy retries it (a fast retry, one pass later). `x` fails in the first
    pass, after `z`'s attempt 1: the decision comes before the retry, so `z` has 1 attempt and ends cancelled; the retry
    that would have completed it never starts."""
    z = TaskNode('z', work('r.z', 'gen_task_declared', declared('ERR_A'), OK), None, ())
    nodes = (task_node('x', 'r.x', None, declared('ERR_A')), z)
    case = case_of(graph('r', nodes, 'z', Ref('x', False), Ref('z', False)))
    found = result(case, _ranked('r.z', 'r.x'))
    assert found.works['r.z'].view == ViewCancelled('parent_ended')
    assert (found.works['r.z'].attempts_min, found.works['r.z'].attempts_max) == (1, 1)
    assert found.works['r.z'].effect == 'absent'


def test_g46_the_ending_skips_a_node_that_was_never_dispatched_and_cancels_a_sleep() -> None:
    """G9 (skips unstarted nodes), G4: `n` waits for `x` and is skipped (no task run). The sleep `s` of 3 units is open and
    is cancelled. The run reaches its end in window 0, not window 3: no node is open."""
    nodes = (
        task_node('x', 'r.x', None, declared('ERR_A')),
        task_node('n', 'r.n', AllOf((Ref('x', False),))),
        SleepNode('s', 3, None),
    )
    case = case_of(graph('r', nodes, 'n', Ref('n', False), Ref('s', True)))
    found = result(case)
    assert found.runs['r'].end == EndFailed(ViewEndJoinNotMet())
    assert found.runs['r'].end_window == 0
    assert set(found.works) == {'r.x'}


def test_g47_the_ending_cancels_a_child_run_that_is_still_open() -> None:
    """G4, G9 (a parent's end cancels its open child): the child sleeps 2 units; `x` fails in window 0; the child ends
    cancelled in window 0 and the graph ends then."""
    child = durable('r.c', Sleep(2))
    nodes = (task_node('x', 'r.x', None, declared('ERR_A')), ChildNode('c', child, None))
    case = case_of(graph('r', nodes, 'x', Ref('x', False), Ref('c', True)))
    found = result(case)
    assert found.runs['r.c'].end == EndCancelled()
    assert found.runs['r.c'].end_window == 0
    assert found.runs['r'].end_window == 0


def test_g48_a_graph_whose_end_join_holds_still_runs_every_node() -> None:
    """G4 speaks of a failing graph only (`GraphEnd`: the graph completes when the join holds after every node ended): with
    the join met by `a`, the slow node `s` still runs to its end in window 3."""
    nodes = (task_node('a', 'r.a'), SleepNode('s', 3, None))
    found = result(case_of(graph('r', nodes, 'a', Ref('a', False), Ref('s', True))))
    assert found.runs['r'].end == EndCompleted({'path': 'r.a'})
    assert found.runs['r'].end_window == 3


# --- the order of a graph's events inside one window (design 3.1: a wake-up comes before an attempt) ----------------


def _child_node(node_id: str, child: Graph | Durable, waits_for: AllOf | AnyOf | None = None) -> ChildNode:
    return ChildNode(node_id, child, waits_for)


def test_g51_a_child_that_ends_with_no_attempt_ends_before_the_task_nodes_that_its_maker_queued() -> None:
    """The child's body runs inside its first wake-up, which comes right after the wake-up that began it and before every
    attempt already queued. It fails there; its maker's wake-up comes next, still before those attempts: the end join cannot
    hold, and the task node of the same wake-up is cancelled before its first attempt. An inline step of the child runs in
    that wake-up too: it is no queued attempt."""
    inline_step = RunStep('inline', work('r.n0.s0', 'gen_task_loss', OK), OnFailReturnOutcome())
    child = durable('r.n0', inline_step, ending=ReturnErr('ERR_C'))
    nodes = (_child_node('n0', child), task_node('n1', 'r.n1'))
    program = graph('r', nodes, 'n0', Ref('n0', False), Ref('n1', False))
    case = Case(GEN_VERSION, ZERO_SEED, 'test_runtime', 'shared_async', program, (), ())
    assert validate(case) == (), validate(case)
    found = result(case)
    assert found.works['r.n1'].view == ViewCancelled('parent_ended')
    assert found.works['r.n1'].attempts_max == 0
    assert found.works['r.n1'].effect == 'absent'


def test_g51b_a_child_that_ends_with_no_attempt_ends_before_an_attempt_that_an_earlier_wake_up_queued() -> None:
    """`t1` is queued by the first wake-up; the end of `t0` is a second wake-up that begins the child `c`. The child fails in its
    first wake-up, which comes before every attempt, so `t1` (queued earlier) has not begun when the ending starts."""
    child = durable('r.c', ending=ReturnErr('ERR_C'))
    nodes = (task_node('t0', 'r.t0'), task_node('t1', 'r.t1'), _child_node('c', child, AllOf((Ref('t0', False),))))
    found = result(case_of(graph('r', nodes, 'c', Ref('c', False), Ref('t1', False))))
    assert found.works['r.t0'].view == ViewCompleted()
    assert found.works['r.t1'].view == ViewCancelled('parent_ended')
    assert found.works['r.t1'].attempts_max == 0


def test_g52_a_child_with_a_queued_attempt_ends_after_the_task_nodes_that_were_queued_before_its_attempt() -> None:
    """The child's step is queued by the child's first wake-up, after the attempt of the task node that its maker queued in
    the wake-up before. The task node runs first; the end of the child comes after the child's own attempt."""
    child = durable('r.n0', run_step('r.n0.s0', 'gen_task_declared', declared('ERR_B'), on_fail=OnFailReturnOutcome()), ending=ReturnErr('ERR_C'))
    nodes = (_child_node('n0', child), task_node('n1', 'r.n1'))
    found = result(case_of(graph('r', nodes, 'n0', Ref('n0', False), Ref('n1', False))))
    assert found.works['r.n1'].view == ViewCompleted()
    assert found.works['r.n1'].attempts_min == 1


def test_g53_the_events_of_a_child_graph_and_of_its_parent_are_taken_in_one_order_over_both() -> None:
    """The parent queues `a` and begins the child graph `c`; `c` queues `x`. `a` ends first and its wake-up queues `b`; then
    `x` fails, so `c` ends failed and the parent's end join cannot hold: `b`, queued before `x` ended, has not run, so it is
    cancelled with no attempt. If each graph took all its events before the other, `b` would run before `x`."""
    c_nodes = (task_node('x', 'r.c.x', None, declared('ERR_B')),)
    c = graph('r.c', c_nodes, 'x', Ref('x', False))
    nodes = (
        task_node('a', 'r.a'),
        _child_node('c', c),
        task_node('b', 'r.b', AllOf((Ref('a', False),))),
    )
    found = result(case_of(graph('r', nodes, 'b', Ref('c', False), Ref('b', False))))
    assert found.works['r.a'].view == ViewCompleted()
    assert found.works['r.b'].view == ViewCancelled('parent_ended')
    assert found.works['r.b'].attempts_max == 0


def _ending_case(runtime: Runtime) -> Case:
    """`a` fails at once; `b`, queued behind it in the same wake-up, has not begun when the ending starts."""
    nodes = (task_node('a', 'r.a', None, declared('ERR_A')), task_node('b', 'r.b', None, OK))
    program = graph('r', nodes, 'b', Ref('a', False), Ref('b', False))
    case = Case(GEN_VERSION, ZERO_SEED, runtime, 'isolated', program, (), ())
    assert validate(case) == (), validate(case)
    return case


def test_g54_a_task_node_that_the_ending_reaches_is_cancelled_before_its_attempt_by_default() -> None:
    found = result(_ending_case('test_runtime'))
    assert found.works['r.b'].view == ViewCancelled('parent_ended')
    assert (found.works['r.b'].attempts_min, found.works['r.b'].attempts_max, found.works['r.b'].effect) == (0, 0, 'absent')


def test_g55_a_live_attempt_that_the_ending_reached_may_have_finished_by_itself() -> None:
    found = result(_ending_case('live'), Choices(picks={'ending_attempts:r.b': '1', 'ending_end:r.b': 'ran_to_end'}))
    assert found.works['r.b'].view == ViewCompleted()
    assert (found.works['r.b'].attempts_min, found.works['r.b'].attempts_max, found.works['r.b'].effect) == (1, 1, 'required')


def test_g56_a_live_attempt_that_the_ending_stopped_may_have_applied_its_effect() -> None:
    found = result(_ending_case('live'), Choices(picks={'ending_attempts:r.b': '1', 'ending_end:r.b': 'stopped'}))
    work = found.works['r.b']
    assert work.view == ViewCancelled('parent_ended')
    assert (work.attempts_min, work.attempts_max, work.effect, work.stopped_attempts) == (1, 1, 'possible', 1)


def test_g57_the_test_runtime_has_a_stepping_order_so_it_allows_no_other_end_of_such_an_attempt() -> None:
    refused = expect(_ending_case('test_runtime'), Choices(picks={'ending_attempts:r.b': '1', 'ending_end:r.b': 'ran_to_end'}))
    assert isinstance(refused, ChoiceRefused)
    assert refused.subject == 'ending_attempts:r.b'


# --- loss codes by crash point (R10, D05) -----------------------------------------------------------------------

TASK_TAKING_POINTS: Final[dict[str, str]] = {
    'CHILD_PROCESS_DIES_IN_BODY': CRASHED_ITS_CHILD_PROCESS,
    'AFTER_BEGIN_COMMIT': LOST_WITH_WORKER,
    'BEFORE_END_COMMIT': LOST_WITH_WORKER,
    'AFTER_WAKE_UP_BEGIN_COMMIT': LOST_WITH_WORKER,
    'BEFORE_WAKE_UP_SLICE_COMMIT': LOST_WITH_WORKER,
    'AFTER_FRONTIER_COMMIT': LOST_WITH_WORKER,
}


def test_g49_each_crash_point_gives_one_loss_code_in_each_mode() -> None:
    """R10: a child that dies in its body (one occupant) ends its attempt `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`; a worker or an
    engine that dies before the end is written ends it `ATTEMPT_LOST_WITH_WORKER`; the other points take no attempt."""
    for mode in CASE_MODES:
        for point in CRASH_POINTS:
            assert loss_code_of_crash_point(point, mode) == TASK_TAKING_POINTS.get(point), (mode, point)


def test_g50b_a_child_that_died_after_an_earlier_occupant_ended_its_attempt_with_the_reused_child_code_only_in_a_live_case() -> None:
    """Executor spec, unexpected death with one occupant: a fresh child is blamed (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`), a reused
    child is not (`ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED`). The test runtime runs each attempt in a fresh child; a live
    worker reuses children."""
    program = durable('r', run_step('r.s0', 'gen_task_none', OK, on_fail=OnFailReturnOutcome()))
    lost = Choices(lost_attempts={'r.s0': {1: LOST_WHEN_REUSED_CHILD_PROCESS_DIED}})
    live = result(dataclasses.replace(case_of(program), runtime='live'), lost)
    assert live.works['r.s0'].view == ViewSystem(LOST_WHEN_REUSED_CHILD_PROCESS_DIED)
    refused = expect(case_of(program), lost)
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'r.s0'


def test_g50_the_view_of_a_lost_attempt_carries_the_code_that_the_engine_gave() -> None:
    """D05: the step ends `Failed` with the code of its lost attempt. A crash of the child gives its own code."""
    case = case_of(durable('r', run_step('r.s0', 'gen_task_none', OK, on_fail=OnFailReturnOutcome())))
    found = result(case, Choices(lost_attempts={'r.s0': {1: CRASHED_ITS_CHILD_PROCESS}}))
    assert found.works['r.s0'].view == ViewSystem(CRASHED_ITS_CHILD_PROCESS)
    assert found.runs['r'].end == EndFailed(ViewOutcomeReturned(ViewSystem(CRASHED_ITS_CHILD_PROCESS)))


def test_g51_a_loss_code_that_no_crash_point_gives_is_refused() -> None:
    """A lost attempt with a code from outside the table of its mode is a choice that breaks a rule: `LOST_WITH_SHARED_CHILD
    _PROCESS` needs two or more occupants in the child, and the test runtime gives one."""
    case = case_of(durable('r', run_step('r.s0', 'gen_task_none', OK)))
    refused = expect(case, Choices(lost_attempts={'r.s0': {1: LOST_WITH_SHARED_CHILD_PROCESS}}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'r.s0'


def test_g52_the_effect_of_a_lost_attempt_is_possible() -> None:
    """D05, design 3.5 (`BEFORE_END_COMMIT`): the body of a lost attempt may have run and applied its effect before the end
    was written, whatever the step then shows. A step that ends in the lost attempt has a possible effect, not an absent one;
    a step that a later attempt completes has a required effect."""
    lost_end = _lost_before_end(case_of(durable('r', run_step('r.s0', 'gen_task_none', OK, on_fail=OnFailReturnOutcome()))))
    found = result(lost_end, Choices(lost_attempts={'r.s0': {1: LOST_WITH_WORKER}}))
    assert found.works['r.s0'].effect == 'possible'
    retried = _lost_before_end(case_of(durable('r', run_step('r.s0', 'gen_task_loss', OK))))
    found = result(retried, Choices(lost_attempts={'r.s0': {1: LOST_WITH_WORKER}}))
    assert found.works['r.s0'].effect == 'required'


def test_g53_every_inbox_item_is_a_wake_cause_whether_or_not_a_wait_uses_it() -> None:
    """G18: a step end, a child end and an outside signal each write an inbox item and a wake-up. The body starts three
    steps and never waits for them, then sleeps: wake causes are the first wake, the timer, and the three step ends."""
    body = (
        StartStepList('L1', (work('r.m0'), work('r.m1'), work('r.m2')), 'none'),
        Sleep(1),
    )
    found = result(case_of(durable('r', *body)))
    assert found.runs['r'].wake_causes == 1 + 1 + 3


# --- refusals (the model never guesses) -------------------------------------------------------------------------


def test_g41_choices_that_break_a_rule_are_refused_with_subject_and_cause() -> None:
    """O11: a database step has no lost attempt. Also refused: a lost attempt that never ran, a pick outside the allowed set."""
    database = RunStep('database', work('r.s0', 'gen_db_step'), CONTINUE)
    refused = expect(case_of(durable('r', database)), Choices(lost_attempts={'r.s0': {1: LOST_WITH_WORKER}}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'r.s0'
    never_ran = expect(case_of(durable('r', run_step('r.s0'))), Choices(lost_attempts={'r.s0': {2: LOST_WITH_WORKER}}))
    assert isinstance(never_ran, ChoiceRefused) and 'never run' in never_ran.cause
    body = (StartStep('L1', work('r.s0')), StartStep('L2', work('r.s1')), WaitFirst((PendingMember('L1'), PendingMember('L2')), 1))
    outside = expect(case_of(durable('r', *body)), Choices(picks={'wait_first:r:2': 'L9'}))
    assert isinstance(outside, ChoiceRefused) and outside.subject == 'wait_first:r:2'


def test_g54_a_pick_outside_the_allowed_set_is_refused_even_when_one_option_is_allowed() -> None:
    """A wait whose only ready member is `L1` allows one answer; an engine that answered `L9` broke the rule. The model refuses
    the pick with the key as subject (the checker reports it as `choice_allowed`)."""
    body = (StartStep('L1', work('r.s0')), WaitFirst((PendingMember('L1'),), 1))
    refused = expect(case_of(durable('r', *body)), Choices(picks={'wait_first:r:1': 'L9'}))
    assert isinstance(refused, ChoiceRefused) and refused.subject == 'wait_first:r:1'


# --- independence and totality ----------------------------------------------------------------------------------

FORBIDDEN_ROOTS: Final[tuple[str, ...]] = ('horsies', 'tests.e2e.scenarios', 'core')


def _imported_modules(source: str) -> list[str]:
    names: list[str] = []
    for node in ast.walk(ast.parse(source)):
        match node:
            case ast.Import(names=aliases):
                names.extend(alias.name for alias in aliases)
            case ast.ImportFrom(module=module) if module is not None:
                names.append(module)
            case _:
                pass
    return names


def test_the_model_imports_nothing_from_the_product() -> None:
    """Design 2.3: the model imports nothing from `horsies` or from `scenarios/`; it is written from the promises."""
    imported = _imported_modules((GENERATED_DIR / 'model.py').read_text())
    assert imported, 'the scan found no import at all'
    for name in imported:
        assert not any(name == root or name.startswith(root + '.') for root in FORBIDDEN_ROOTS), name


def test_the_import_scan_refuses_a_product_import() -> None:
    assert _imported_modules('from horsies import app\nimport horsies.core') == ['horsies', 'horsies.core']
    flagged = [n for n in _imported_modules('import horsies.core') if n.startswith('horsies')]
    assert flagged == ['horsies.core']


def test_the_model_reads_no_core_source() -> None:
    text = (GENERATED_DIR / 'model.py').read_text()
    assert 'core/src' not in text.replace('`core/src`', '')


def test_the_model_ends_on_every_generated_case() -> None:
    """Totality over 10,000 seeds: no refusal, every run of the case has an end, every work has an expectation, and the
    expectation is a fixed point of its own picks (feeding the picks back gives the same result)."""
    for seed in range(CASE_SEEDS_FOR_TOTALITY):
        case = generate(seed)
        found = expect(case)
        assert isinstance(found, Expectation), f'seed {seed}: {found}'
        assert found.open_runs == frozenset(), f'seed {seed}: runs still open {sorted(found.open_runs)}'
        picks = {p.key: p.taken for p in found.choice_points if isinstance(p, PickChoice)}
        sets = {p.key: p.taken for p in found.choice_points if isinstance(p, EndedSetChoice)}
        again = expect(case, Choices(picks=picks, ended_sets=sets))
        assert isinstance(again, Expectation)
        assert again.runs == found.runs and again.works == found.works, f'seed {seed}: picks are not a fixed point'
        assert again.signals == found.signals


def test_every_allowed_option_of_a_pick_point_is_followed() -> None:
    """For many cases, choosing each allowed option of the first pick point gives a result with that pick taken."""
    checked = 0
    for seed in range(3000):
        case = generate(seed)
        found = expect(case)
        assert isinstance(found, Expectation)
        pick = next((p for p in found.choice_points if isinstance(p, PickChoice)), None)
        if pick is None:
            continue
        for option in sorted(pick.allowed):
            followed = expect(case, Choices(picks={pick.key: option}))
            assert isinstance(followed, Expectation), f'seed {seed} option {option}: {followed}'
            assert followed.open_runs == frozenset()
        checked += 1
    assert checked >= 20, f'only {checked} cases had a pick point'


def test_view_and_end_json_forms_are_stable() -> None:
    assert view_json(ViewOutcomeReturned(ViewDeclared('ERR_A'))) == {
        'class': 'outcome_returned',
        'cause': {'class': 'declared_error', 'code': 'ERR_A'},
    }
    assert end_json(EndFailed(ViewCompleted())) == {'end': 'FAILED', 'view': {'class': 'completed'}}
    assert end_json(EndCancelled()) == {'end': 'CANCELLED', 'cause': 'parent_ended'}
