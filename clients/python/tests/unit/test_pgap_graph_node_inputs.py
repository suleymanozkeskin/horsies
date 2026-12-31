# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""The stored input of a graph node: its wire form for each type, its independence from the caller's objects after the
builder call, and the inputs and names that the wire cannot hold."""

from __future__ import annotations

import datetime
import decimal
import enum
import json
import uuid
from dataclasses import dataclass, field
from zoneinfo import ZoneInfo

import pydantic
import pytest

import perennial
from perennial import AllOf, GraphBuilder, GraphEnd
from tests.unit.test_graph_builder import _StepIn, _build_graph_json, _g_step
from tests.unit.test_pt_graph_check import _check, _graph, _problems


class Color(enum.Enum):
    RED = 'red'


@dataclass(frozen=True)
class Wire:
    when: datetime.datetime
    amount: decimal.Decimal
    blob: bytes
    ident: uuid.UUID
    color: Color
    day: datetime.date
    span: datetime.timedelta


@dataclass
class Basket:
    items: list[int] = field(default_factory=lambda: [])
    labels: dict[str, list[int]] = field(default_factory=lambda: {})


@perennial.task(
    'pgap_wire',
    execution=perennial.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _wire_task(attempt: perennial.AsyncAttempt, value: Wire) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return perennial.Ok(1)


@perennial.task(
    'pgap_basket',
    execution=perennial.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _basket_task(attempt: perennial.AsyncAttempt, value: Basket) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return perennial.Ok(1)


class OpenNote(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(extra='allow')
    label: str


@perennial.task(
    'pgap_open',
    execution=perennial.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _open_task(attempt: perennial.AsyncAttempt, value: OpenNote) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return perennial.Ok(1)


@perennial.durable_function(
    'pgap_wire_child',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(datetime.timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
)
async def _wire_child(ctx: perennial.AsyncWorkflowContext, value: Wire) -> perennial.WorkflowResult[int]:
    _ = (ctx, value)
    return perennial.Ok(1)


# The expected texts are written out by hand from the wire rules: UTC ISO text for an aware datetime, the digits of a
# Decimal as text, standard base64 for bytes, the hyphenated text of a UUID, the value of an enum member, ISO text
# for a date, whole microseconds for a timedelta.
_WIRE_VALUE = Wire(
    when=datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone(datetime.timedelta(hours=2))),
    amount=decimal.Decimal('1.50'),
    blob=b'\xff\x00',
    ident=uuid.UUID(int=5),
    color=Color.RED,
    day=datetime.date(2026, 2, 3),
    span=datetime.timedelta(seconds=90),
)
_WIRE_FORM = (
    '{"when":"2026-01-02T01:04:05+00:00","amount":"1.50","blob":"/wA=","ident":"00000000-0000-0000-0000-000000000005",'
    '"color":"red","day":"2026-02-03","span":90000000}'
)


def _stored_inputs(blueprint: str) -> dict[str, str]:
    """The stored input text of each node of a blueprint, by node id."""
    stored: dict[str, str] = {}
    for node in json.loads(blueprint)['nodes']:
        (body,) = node['body'].values()
        stored[node['node_id']] = body['static_input_json']
    return stored


def test_a_task_node_stores_each_value_of_its_input_in_the_wire_form_of_its_type() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('wired', _wire_task, _WIRE_VALUE)
        return g.end(output=node, completes_when=AllOf(node))

    stored = _stored_inputs(_build_graph_json(_graph('pgap_wire_task', build), _StepIn(label='x', value=1)))
    assert stored == {'wired': _WIRE_FORM}


def test_a_child_node_stores_each_value_of_its_input_in_the_wire_form_of_its_type() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.child('wired', _wire_child, _WIRE_VALUE)
        return g.end(output=node, completes_when=AllOf(node))

    stored = _stored_inputs(_build_graph_json(_graph('pgap_wire_child_graph', build), _StepIn(label='x', value=1)))
    assert stored == {'wired': _WIRE_FORM}


def test_a_change_that_the_caller_makes_to_its_objects_after_the_builder_call_does_not_reach_the_stored_input() -> None:
    caller_basket = Basket(items=[1, 2], labels={'a': [3]})
    caller_data = _StepIn(label='kept', value=1)
    built: dict[str, str] = {}

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        first = g.task('basket', _basket_task, caller_basket)
        second = g.task('step', _g_step, caller_data)
        caller_basket.items.append(99)
        caller_basket.labels['a'].append(98)
        caller_basket.labels['b'] = [97]
        built.update(_stored_inputs(g._state.to_blueprint_json(g.end(output=first, completes_when=AllOf(first, second)))))
        return g.end(output=first, completes_when=AllOf(first, second))

    _build_graph_json(_graph('pgap_isolated', build), _StepIn(label='x', value=1))
    assert built['basket'] == '{"items":[1,2],"labels":{"a":[3]}}'
    assert built['step'] == '{"label":"kept","value":1}'


@pytest.mark.parametrize(
    ('value', 'phrase'),
    [
        pytest.param(type('Plain', (), {})(), 'cannot cross the wire', id='plain-object'),
        pytest.param(float('nan'), 'non-finite float', id='nan'),
        pytest.param({1: 2, '1': 3}, 'key must be str', id='keys-that-collide-as-text'),
        pytest.param({(1, 2): 3}, 'key must be str', id='tuple-key'),
    ],
)
def test_a_node_input_that_the_wire_cannot_hold_is_a_builder_refusal_of_the_check_that_names_the_cause(
    value: object, phrase: str  # SAFETY: the parametrized cases give a node input of any type: objects, floats and dicts that the wire cannot hold
) -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('bad', _g_step, _StepIn(label=value, value=1))  # pyright: ignore[reportArgumentType]  # SAFETY: the case gives a label that is no text, to see the refusal of the check
        return g.end(output=node, completes_when=AllOf(node))

    problems = _problems(_check(_graph('pgap_bad_input', build)))
    assert [code for code, _subject, _detail in problems] == ['GRAPH_BUILDER_RAISED_ON_CHECK_INPUT']
    assert phrase in problems[0][2], problems


def _open_note() -> OpenNote:
    return OpenNote(label='x', note='kept by the model')  # pyright: ignore[reportCallIssue]  # SAFETY: the model allows a member that it does not declare; the test gives one on purpose


def _basket_with_a_note() -> Basket:
    basket = Basket()
    basket.note = 'x'  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: the test sets a member that the class does not declare, to see that the builder refuses it
    return basket


@pytest.mark.parametrize('kind', ['pydantic', 'dataclass'])
def test_a_node_input_with_a_member_that_its_type_does_not_name_is_a_builder_refusal_that_names_its_place(kind: str) -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('open', _open_task, _open_note()) if kind == 'pydantic' else g.task('open', _basket_task, _basket_with_a_note())
        return g.end(output=node, completes_when=AllOf(node))

    place = r'\[entry 1\]' if kind == 'pydantic' else r'\[entry 2\]'
    with pytest.raises(perennial.PerennialDefect, match=f'{place}: the member is not named by its type'):
        _ = _build_graph_json(_graph('pgap_open_input', build), _StepIn(label='x', value=1))


def test_a_node_id_with_a_lone_surrogate_is_a_builder_refusal_of_the_check_that_names_the_surrogate() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('a\ud800', _g_step, data)
        return g.end(output=node, completes_when=AllOf(node))

    problems = _problems(_check(_graph('pgap_surrogate_id', build)))
    assert [code for code, _subject, _detail in problems] == ['TEXT_NOT_UTF8']
    assert 'node id' in problems[0][2]


def test_a_graph_name_with_a_lone_surrogate_is_a_check_problem_and_not_a_raised_error() -> None:
    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('a', _g_step, data)
        return g.end(output=node, completes_when=AllOf(node))

    result = _check(_graph('pgap_surrogate_name\ud800', build))
    assert isinstance(result, perennial.Err), result
    assert isinstance(result.error, perennial.InvalidConfig), result
    problems = [(p.code, p.subject.text) for p in result.error.problems]
    assert problems == [(perennial.CheckProblemCode.TEXT_NOT_UTF8, 'workflow name')]


def test_a_schedule_name_with_a_lone_surrogate_is_a_check_problem_and_not_a_raised_error() -> None:
    schedule = perennial.Schedule(
        'pgap_schedule\ud800',
        target=_wire_task,
        input=Wire(
            when=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            amount=decimal.Decimal('1'),
            blob=b'',
            ident=uuid.UUID(int=1),
            color=Color.RED,
            day=datetime.date(2026, 1, 1),
            span=datetime.timedelta(seconds=1),
        ),
        pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    result = perennial.check(perennial.Definitions(tasks=(_wire_task,), schedules=perennial.ScheduleSet('test', (schedule,))))
    assert isinstance(result, perennial.Err), result
    assert isinstance(result.error, perennial.InvalidConfig), result
    problems = [(p.code, p.subject.text) for p in result.error.problems]
    assert problems == [(perennial.CheckProblemCode.TEXT_NOT_UTF8, 'schedule name')]
