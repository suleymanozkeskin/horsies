"""The input of an end hook as a value of a program: the sample of a check, and the input that a run carries into its next
segment."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Final, Never, cast

import pytest

import perennial

import perennial.sets
from perennial.core.codec import decode_bytes
from perennial.core.durable import DurableContextEngine

_AT: Final[datetime] = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
_SUBJECT: Final[perennial.ReasonSubject] = perennial.ReasonSubject(call=perennial.CallName.WAIT, target=None)
_FAILED = perennial.NotCompleted(perennial.BuiltInFailure(code=perennial.BuiltInCode.TASK_TIMEOUT, ended_at=_AT, subject=_SUBJECT, detail='x'))
_CANCELLED = perennial.NotCompleted(
    perennial.Cancelled(code=perennial.CancelCause.TASK_RUN_CANCELLED_BY_OPERATOR, ended_at=_AT, subject=_SUBJECT, detail='x')
)
_LATE = perennial.NotCompleted(
    perennial.DeadlinePassed(code=perennial.DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT, ended_at=_AT, subject=_SUBJECT, detail='x')
)
_JOIN = perennial.NotCompleted(perennial.EndJoinNotMet(not_completed=('a',), total=1, ended_at=_AT, subject=_SUBJECT, detail='x'))
_RELEASED = perennial.NotCompleted(
    perennial.ChildStepKeptRunning(child=perennial.WorkflowRunId(uuid.UUID(int=1)), parent_ended_at=_AT, subject=_SUBJECT, detail='x')
)


class _Declined(perennial.Error, code='HOOK_INPUT_DECLINED'):
    amount: int


@dataclass(frozen=True)
class _Order:
    id: str


_ENDS: Final = [
    pytest.param(perennial.Completed(2), 'COMPLETED', id='completed'),
    pytest.param(_Declined(amount=3), 'FAILED', id='declared_error'),
    pytest.param(_FAILED, 'FAILED', id='system_failure'),
    pytest.param(_JOIN, 'FAILED', id='end_join_not_met'),
    pytest.param(_CANCELLED, 'CANCELLED', id='cancelled'),
    pytest.param(_LATE, 'DEADLINE_PASSED', id='deadline_passed'),
]


type _RunEnd = perennial.sets.ChildOutcome[int, _Declined] | perennial.NotCompleted[perennial.EndJoinNotMet]
type _StepEnd = perennial.sets.StepOutcome[int, _Declined] | perennial.NotCompleted[perennial.EndJoinNotMet]


@pytest.mark.parametrize(('end', 'kind'), _ENDS)
def test_a_sample_of_a_run_end_has_the_end_kind_of_its_end(end: _RunEnd, kind: str) -> None:
    sample = perennial.RunEndHookInput[_Order, int, _Declined].for_check(input=_Order('o1'), end=end)
    assert (sample.input, sample.end, sample.end_kind) == (_Order('o1'), end, perennial.RunEndKind(kind))
    assert sample.run.workflow_name is perennial.NOT_KNOWN


@pytest.mark.parametrize(('end', 'kind'), _ENDS)
def test_a_sample_of_a_step_end_has_the_end_kind_of_its_end(end: _StepEnd, kind: str) -> None:
    sample = perennial.StepEndHookInput[_Order, int, _Declined].for_check(input=_Order('o1'), end=end)
    assert (sample.step, sample.input, sample.end, sample.end_kind) == (1, _Order('o1'), end, perennial.StepEndKind(kind))


def test_only_a_step_can_end_with_a_kept_child() -> None:
    sample = perennial.StepEndHookInput[_Order, int, Never].for_check(input=_Order('o1'), end=_RELEASED)
    assert sample.end_kind is perennial.StepEndKind.CHILD_KEPT_RUNNING


# The text that the core writes for a hook, with a number that Python writes in another way.
_STORED: Final[bytes] = json.dumps(
    {
        'end_hook_input': 2,
        'subject': 'RUN_END',
        'run_id': '0192f6b0-0000-7000-8000-000000000001',
        'form': 'DURABLE_FUNCTION',
        'workflow_name': 'hooked_flow',
        'workflow_version': 1,
        'input': {'id': 'o1'},
        'end_kind': 'COMPLETED',
        'end_cause': {'kind': 'NONE'},
        'outcome': {'kind': 'VALUE', 'value': 7},
        'ended_at': '2026-12-22T12:00:00+00:00',
    }
).encode().replace(b'"value": 7', b'"value": 7.0e0')

_HOOK_INPUT: Final[object] = perennial.RunEndHookInput[_Order, float, Never]


class _Core:
    """Takes the call of a new segment and answers it as the core does."""

    origin = root_origin = {'kind': 'SENT_BY_CALLER'}  # noqa: RUF012 -- the shape of the native context

    def __init__(self) -> None:
        self.carried: list[bytes] = []

    def new_segment(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        _ = meta
        self.carried.append(values)
        answer = {'kind': 'new_segment', 'carry': {'offset': 0, 'length': len(values)}, 'target_version': None}
        return True, json.dumps({'answer': answer}).encode(), values


def _engine(core: _Core) -> DurableContextEngine:
    # SAFETY: the engine reads the two origins of the native context when it is made, and `new_segment` for the call.
    native = cast('Any', core)
    return DurableContextEngine(native, 'after', value_codec=None)


# SAFETY: `new_segment` reads the name, the version and the input type of its workflow, and the type is a type expression.
def _workflow(input_type: object) -> perennial.DurableFunction[Any, Any, Any]:
    # SAFETY: a namespace with the three members that `new_segment` reads stands in for the definition.
    return cast('Any', SimpleNamespace(name='after', version=1, _input_type=input_type))


def test_a_run_that_an_end_hook_started_carries_its_input_into_the_next_segment_as_it_was_stored() -> None:
    core = _Core()
    read = decode_bytes(_STORED, _HOOK_INPUT)
    assert isinstance(read, perennial.Ok), read
    answer = _engine(core).new_segment(_workflow(_HOOK_INPUT), read.value)
    assert isinstance(answer, perennial.Ok), answer
    assert core.carried == [_STORED]


def test_a_hook_input_that_the_next_version_does_not_take_is_a_defect() -> None:
    read = decode_bytes(_STORED, _HOOK_INPUT)
    assert isinstance(read, perennial.Ok), read
    with pytest.raises(perennial.PerennialDefect, match='does not fit the input type'):
        _engine(_Core()).new_segment(_workflow(int), read.value)


def test_a_sample_of_a_check_is_no_input_of_a_segment() -> None:
    sample = perennial.RunEndHookInput[_Order, float, Never].for_check(input=_Order('o1'), end=perennial.Completed(7.0))
    with pytest.raises(perennial.PerennialDefect, match='the carried input cannot be encoded'):
        _engine(_Core()).new_segment(_workflow(_HOOK_INPUT), sample)
