"""`serve` gives the signal handlers of the program back, and a stop never takes a wrong value for a choice."""

from __future__ import annotations

import asyncio
import os
import signal
import uuid
from collections.abc import Callable, Iterator
from datetime import timedelta
from types import FrameType
from typing import Any, cast

import pytest
import uvloop

import perennial
from perennial.core.stop_choices import cancel_scope_text, running_steps_text
from perennial.core.worker.stop_signals import stop_signals_go_to

type _Handler = Callable[[int, FrameType | None], object] | int

_STOPS = (signal.SIGINT, signal.SIGTERM)


class _Stop:
    def __init__(self) -> None:
        self.triggers = 0

    def trigger(self) -> None:
        self.triggers += 1


@pytest.fixture(autouse=True)
def _handlers_of_the_test_process() -> Iterator[None]:
    before = [(stop, signal.getsignal(stop)) for stop in _STOPS]
    yield
    for stop, handler in before:
        signal.signal(stop, handler)


@pytest.mark.parametrize('stop', _STOPS)
def test_a_handler_of_the_program_is_back_after_the_block_also_when_the_block_raises(stop: signal.Signals) -> None:
    seen: list[int] = []

    def own(number: int, _frame: FrameType | None) -> None:
        seen.append(number)

    signal.signal(stop, own)
    asked = _Stop()
    with pytest.raises(LookupError):
        with stop_signals_go_to(asked):
            os.kill(os.getpid(), stop)
            raise LookupError
    assert (asked.triggers, seen) == (1, [])
    assert signal.getsignal(stop) is own


@pytest.mark.parametrize('new_loop', [asyncio.new_event_loop, uvloop.new_event_loop], ids=['asyncio', 'uvloop'])
def test_a_handler_of_the_loop_still_runs_inside_the_block_and_after_it(new_loop: Callable[[], asyncio.AbstractEventLoop]) -> None:
    async def program() -> tuple[int, int, int]:
        seen: list[str] = []
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, seen.append, 'stop')
        asked = _Stop()
        with stop_signals_go_to(asked):
            asyncio.get_running_loop().call_later(0.05, os.kill, os.getpid(), signal.SIGTERM)
            await asyncio.sleep(0.3)
        inside = len(seen)
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.sleep(0.1)
        return asked.triggers, inside, len(seen)

    with asyncio.Runner(loop_factory=new_loop) as runner:
        assert runner.run(program()) == (1, 1, 2)


def test_a_thread_that_is_not_the_main_thread_leaves_the_handlers() -> None:
    before = [signal.getsignal(stop) for stop in _STOPS]

    async def program() -> list[object]:
        def in_thread() -> list[object]:
            with stop_signals_go_to(_Stop()):
                return [signal.getsignal(stop) for stop in _STOPS]

        return await asyncio.to_thread(in_thread)

    with asyncio.Runner() as runner:
        inside = runner.run(program())
    assert inside[1] == before[1]


def test_a_handler_that_python_did_not_install_is_not_put_back(monkeypatch: pytest.MonkeyPatch) -> None:
    given: list[_Handler] = []

    def signal_of_a_foreign_handler(_stop: signal.Signals, handler: _Handler | None) -> None:
        """`signal.signal` gives `None` for a handler that no Python code installed, and it takes no `None`."""
        assert handler is not None
        given.append(handler)

    with monkeypatch.context() as patched:
        patched.setattr(signal, 'signal', signal_of_a_foreign_handler)
        with stop_signals_go_to(_Stop()):
            pass
    assert len(given) == 2, 'one handler for each stop signal, and none put back'


@pytest.mark.parametrize('scope', list(perennial.CancelScope))
def test_each_cancel_scope_has_its_own_text(scope: perennial.CancelScope) -> None:
    assert cancel_scope_text(scope, 'cancel') == scope.value


@pytest.mark.parametrize('steps', list(perennial.RunningSteps))
def test_each_choice_of_the_running_steps_has_its_own_text(steps: perennial.RunningSteps) -> None:
    assert running_steps_text(steps, 'cancel') == steps.value


_QUEUE = perennial.Queue('stop_choices', priority=1)


@perennial.task(
    'stop_choice_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _task(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(number)


@perennial.durable_function(
    'stop_choice_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _flow(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(number)


_DEFINITIONS = perennial.Definitions(tasks=(_task,), workflows=(_flow,))
_NEVER_ANSWERS = perennial.Database(url='postgresql://postgres@127.0.0.1:1/never_answers')
# SAFETY: a caller without a type checker gives these texts; the test does the same.
_SCOPE_AS_TEXT = cast('Any', 'ONLY_IF_NOT_RUNNING')
# SAFETY: as above.
_STEPS_AS_TEXT = cast('Any', 'LET_RUNNING_STEPS_FINISH')
_WRONG = 'gave a value of the type `str`'


def test_a_text_in_place_of_a_choice_is_a_defect_of_the_blocking_calls() -> None:
    created = perennial.Perennial.create(_DEFINITIONS, database=_NEVER_ANSWERS, give_up_after=timedelta(0))
    assert isinstance(created, perennial.Ok), created
    task_run, run = _task.ref(perennial.TaskRunId(uuid.uuid4())), _flow.ref(perennial.WorkflowRunId(uuid.uuid4()))
    with created.value as app:
        with pytest.raises(perennial.PerennialDefect, match=_WRONG):
            app.cancel(task_run, scope=_SCOPE_AS_TEXT, reason='r')
        with pytest.raises(perennial.PerennialDefect, match=_WRONG):
            app.cancel(run, running_steps=_STEPS_AS_TEXT, reason='r')
        with pytest.raises(perennial.PerennialDefect, match=_WRONG):
            app.fail(run, running_steps=_STEPS_AS_TEXT, reason='r')


@pytest.mark.asyncio
async def test_a_text_in_place_of_a_choice_is_a_defect_of_the_async_calls() -> None:
    created = perennial.AsyncPerennial.create(_DEFINITIONS, database=_NEVER_ANSWERS, give_up_after=timedelta(0))
    assert isinstance(created, perennial.Ok), created
    task_run, run = _task.ref(perennial.TaskRunId(uuid.uuid4())), _flow.ref(perennial.WorkflowRunId(uuid.uuid4()))
    async with created.value as app:
        with pytest.raises(perennial.PerennialDefect, match=_WRONG):
            await app.cancel(task_run, scope=_SCOPE_AS_TEXT, reason='r')
        with pytest.raises(perennial.PerennialDefect, match=_WRONG):
            await app.cancel(run, running_steps=_STEPS_AS_TEXT, reason='r')
        with pytest.raises(perennial.PerennialDefect, match=_WRONG):
            await app.fail(run, running_steps=_STEPS_AS_TEXT, reason='r')
