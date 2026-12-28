# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live sample, part 2: the pieces of a live run that need no process: the hold text, the planted bug, the quiet judge, the
worker locators and the live apps. No database, no build."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, get_args


type _HistoryEvent = (
    perennial.WakeUpEndedEvent | perennial.WorkflowRunStartedEvent | perennial.WorkflowRunEndedEvent | perennial.SignalAcceptedEvent
)

import uuid

import perennial
import pytest
from tests.e2e.generated.case import Mode
from tests.e2e.generated.live_app import live_app, locator_of
from tests.e2e.generated.live_hold import (
    HOLD_VARIABLE,
    PLANT_VARIABLE,
    HeldGate,
    HoldTextError,
    PlantedBug,
    PlantTextError,
    body_timeout,
    held_gates,
    hold_text,
    planted_bug,
)
from tests.e2e.generated.live_quiet import Busy, Quiet, Sweep, judge_sweep, waits_for_its_workflow_run
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT

T0 = datetime(2026, 12, 19, 12, 0, 0, tzinfo=timezone.utc)


def at(seconds: int) -> datetime:
    return T0 + timedelta(seconds=seconds)


# --- The hold and the plant ------------------------------------------------------------------------------------------


def test_the_hold_text_round_trips(monkeypatch: pytest.MonkeyPatch) -> None:
    gates: frozenset[HeldGate] = frozenset({('before_effect', 'r.s1'), ('after_effect', 'r.s0')})
    monkeypatch.setenv(HOLD_VARIABLE, hold_text(gates))
    assert held_gates() == gates


def test_equal_sets_give_equal_hold_text() -> None:
    first: frozenset[HeldGate] = frozenset({('before_effect', 'a'), ('after_effect', 'b')})
    second: frozenset[HeldGate] = frozenset({('after_effect', 'b'), ('before_effect', 'a')})
    assert hold_text(first) == hold_text(second)


def test_no_hold_variable_holds_nothing_and_keeps_the_body_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(HOLD_VARIABLE, raising=False)
    assert held_gates() == frozenset()
    assert body_timeout() == BODY_TIMEOUT


def test_a_held_gate_lifts_the_body_timeout_above_the_gate_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(HOLD_VARIABLE, hold_text(frozenset({('before_effect', 'r.s0')})))
    assert body_timeout() == GATED_BODY_TIMEOUT


@pytest.mark.parametrize(
    'text',
    ['not json', '{"a": 1}', '["before_effect"]', '[["during_effect", "r.s0"]]', '[["before_effect", 3]]', '[["before_effect", "a", "b"]]'],
)
def test_a_hold_text_that_is_not_a_list_of_stage_and_path_pairs_is_refused(monkeypatch: pytest.MonkeyPatch, text: str) -> None:
    monkeypatch.setenv(HOLD_VARIABLE, text)
    with pytest.raises(HoldTextError, match=HOLD_VARIABLE):
        held_gates()


def test_no_plant_variable_plants_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PLANT_VARIABLE, raising=False)
    assert planted_bug() is PlantedBug.NONE


@pytest.mark.parametrize('bug', list(PlantedBug))
def test_each_planted_bug_is_read_from_its_text(monkeypatch: pytest.MonkeyPatch, bug: PlantedBug) -> None:
    monkeypatch.setenv(PLANT_VARIABLE, bug.value)
    assert planted_bug() is bug


def test_an_unknown_plant_text_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(PLANT_VARIABLE, 'no_such_bug')
    with pytest.raises(PlantTextError, match=PLANT_VARIABLE):
        planted_bug()


# --- The apps ---------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize('mode', get_args(Mode))
def test_each_mode_has_an_app_that_a_worker_locator_names(mode: Mode, monkeypatch: pytest.MonkeyPatch) -> None:
    import tests.e2e.generated.live_app as module

    monkeypatch.setenv(ledger.DATABASE_URL_VARIABLE, 'postgresql://postgres@127.0.0.1:55433/postgres')  # created, never opened
    module_name, _, attribute = locator_of(mode).partition(':')
    assert module_name == module.__name__
    match mode:
        case 'isolated':
            assert attribute == 'app_isolated'
            assert module.app_isolated is live_app(mode)
        case 'shared_async':
            assert attribute == 'app_shared_async'
            assert module.app_shared_async is live_app(mode)
        case 'shared_thread':
            assert attribute == 'app_shared_thread'
            assert module.app_shared_thread is live_app(mode)
        case 'mixed':
            assert attribute == 'app_mixed'
            assert module.app_mixed is live_app(mode)


def test_an_unknown_app_name_is_an_attribute_error() -> None:
    import tests.e2e.generated.live_app as module

    with pytest.raises(AttributeError):
        module.app_no_such_mode  # noqa: B018


# --- The quiet judge --------------------------------------------------------------------------------------------------


def wake_up(began: int, ended_how: perennial.WakeUpEndCode = perennial.WakeUpEndCode.SUSPENDED) -> tuple[datetime, _HistoryEvent]:
    event = perennial.WakeUpEndedEvent(None, None, 1, at(began), at(began + 1), 0, ended_how, None, None)  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    return at(began + 1), event


def started() -> tuple[datetime, _HistoryEvent]:
    return at(0), perennial.WorkflowRunStartedEvent(None, 'gen_durable', 1, None)  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def ended() -> tuple[datetime, _HistoryEvent]:
    return at(30), perennial.WorkflowRunEndedEvent(None, perennial.RunEndKind.COMPLETED, None)  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def accepted(second: int) -> tuple[datetime, _HistoryEvent]:
    return at(second), perennial.SignalAcceptedEvent(None, 'gen_note', perennial.SignalDelivery.BUFFERED)  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def sweep(
    histories: dict[str, list[tuple[datetime, Any]]],  # SAFETY: a history is the list of the events of a run: each event is a class of the history of the app
    *,
    task_ends: dict[str, datetime | None] | None = None,
    makers: dict[str, str | None] | None = None,
    open_tasks: tuple[str, ...] = (),
) -> Sweep:
    return Sweep(open_tasks, histories, task_ends or {}, makers or {path: None for path in histories})


def test_a_run_whose_last_wake_up_suspended_after_every_cause_is_quiet() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5)]}))
    assert result == Quiet(frozenset({'r'}))


def test_an_open_task_run_is_not_quiet() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5)]}, open_tasks=('gen_task_none OPEN RUNNING',)))
    assert result == Busy('task runs', 'gen_task_none OPEN RUNNING')


def test_a_run_with_no_wake_up_yet_is_not_quiet() -> None:
    result = judge_sweep(sweep({'r': [started()]}))
    assert result == Busy('r', 'the last history event is not a wake-up end')


def test_a_wake_up_that_ended_by_re_arming_for_a_later_timer_is_quiet() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5, perennial.WakeUpEndCode.RE_ARMED)]}))
    assert result == Quiet(frozenset({'r'}))


def test_a_wake_up_that_quarantined_the_run_is_quiet_because_the_run_waits_for_an_outside_cancel() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5, perennial.WakeUpEndCode.QUARANTINED_WORKFLOW_RUN)]}))
    assert result == Quiet(frozenset({'r'}))


def test_a_wake_up_that_yielded_has_more_work_now_and_is_not_quiet() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5, perennial.WakeUpEndCode.YIELDED)]}))
    assert result == Busy('r', 'the last wake-up ended YIELDED')


def test_a_wake_up_that_a_worker_loss_ended_is_not_quiet() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5, perennial.WakeUpEndCode.WORKER_LOST)]}))
    assert result == Busy('r', 'the last wake-up ended WORKER_LOST')


def test_a_task_that_ended_after_the_last_wake_up_began_is_not_quiet() -> None:
    result = judge_sweep(
        sweep({'r': [started(), wake_up(5)]}, task_ends={'r.s0': at(6)}, makers={'r': None, 'r.s0': 'r'})
    )
    assert result == Busy('r', 'a cause came after the last wake-up began')


def test_a_task_that_ended_after_a_quarantining_wake_up_began_is_quiet_because_a_blocked_run_takes_no_wake_up_for_it() -> None:
    result = judge_sweep(
        sweep(
            {'r': [started(), wake_up(5, perennial.WakeUpEndCode.QUARANTINED_WORKFLOW_RUN)]},
            task_ends={'r.s0': at(6)},
            makers={'r': None, 'r.s0': 'r'},
        )
    )
    assert result == Quiet(frozenset({'r'}))


def test_a_task_that_ended_before_the_last_wake_up_began_is_quiet() -> None:
    result = judge_sweep(
        sweep({'r': [started(), wake_up(5)]}, task_ends={'r.s0': at(4)}, makers={'r': None, 'r.s0': 'r'})
    )
    assert result == Quiet(frozenset({'r'}))


def test_a_task_that_ended_at_the_instant_the_last_wake_up_began_is_not_quiet() -> None:
    result = judge_sweep(
        sweep({'r': [started(), wake_up(5)]}, task_ends={'r.s0': at(5)}, makers={'r': None, 'r.s0': 'r'})
    )
    assert isinstance(result, Busy)


def test_a_task_run_that_has_no_end_time_is_no_cause() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5)]}, task_ends={'r.s0': None}, makers={'r': None, 'r.s0': 'r'}))
    assert isinstance(result, Quiet)


def test_a_signal_accepted_after_the_last_wake_up_began_is_not_quiet() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5), accepted(8)]}))
    assert result == Busy('r', 'the last history event is not a wake-up end')


def test_a_signal_accepted_before_the_last_wake_up_began_is_quiet() -> None:
    assert isinstance(judge_sweep(sweep({'r': [started(), accepted(2), wake_up(5)]})), Quiet)


def test_a_child_that_ended_after_the_parents_last_wake_up_began_is_not_quiet() -> None:
    child_history = [started(), wake_up(6), ended()]
    result = judge_sweep(
        sweep({'r': [started(), wake_up(5)], 'r.s0': child_history}, makers={'r': None, 'r.s0': 'r'})
    )
    assert result == Busy('r', 'a cause came after the last wake-up began')


def test_an_ended_run_is_no_waiting_run_and_needs_no_wake_up() -> None:
    result = judge_sweep(sweep({'r': [started(), wake_up(5), ended()]}))
    assert result == Quiet(frozenset())


def _task_run_in(state: perennial.TaskRunStateCode) -> perennial.TaskRunSummary:
    return perennial.TaskRunSummary(
        perennial.TaskRunId(uuid.UUID(int=1)), perennial.RunForm.TASK, 'gen_task_none', perennial.TaskRunOpen(state), T0  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    )


def test_a_task_run_that_waits_for_its_workflow_run_is_not_one_that_a_worker_or_a_timer_will_move() -> None:
    assert waits_for_its_workflow_run(_task_run_in(perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN))


@pytest.mark.parametrize('code', [perennial.TaskRunStateCode.WAITING, perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING])
def test_a_task_run_in_another_open_state_is_still_work(code: perennial.TaskRunStateCode) -> None:
    assert not waits_for_its_workflow_run(_task_run_in(code))
