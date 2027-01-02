"""What `check` reads in the types of a definition: the reply of a signal, a model whose fields have aliases, the key field
of a run limit, and the input of a task that an end hook of a graph node starts. The scan of the types needs no core."""

from __future__ import annotations

import enum
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, Literal, NamedTuple, NotRequired, TypedDict

import pytest
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

import perennial
from perennial import AllOf, EndHook, Execution, GraphBuilder, GraphEnd, StepEndHookInput
from perennial.core.client_checks import run_client_checks
from perennial.core.codec import decode_bytes, encode_value

SECOND = timedelta(seconds=1)
LIMIT = perennial.RunLimit('types_and_keys', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)


def _host_problems(definitions: perennial.Definitions) -> list[tuple[str, str]]:
    """The code and the detail of each problem that the client itself finds."""
    return [(str(problem['code']), problem['detail']) for problem in run_client_checks(definitions).host_problems]


# SAFETY: `input_type` is any type expression that a task can declare: the test declares one task for each.
def _task_with_input(input_type: Any, run_limit: perennial.KeyedRunLimit | None = None) -> perennial.Task[Any, int, Any]:
    # SAFETY: `input_type` takes the place of this annotation below, before the decorator reads it.
    async def body(attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[int]:
        _ = (attempt, value)
        return perennial.Ok(1)

    body.__annotations__['value'] = input_type
    return perennial.task('typed_task', execution=Execution.SHARED, timeout=SECOND, run_limit=run_limit)(body)


# --- the reply of a signal


class Approval(NamedTuple):
    by: str


@perennial.signal('asks_for_approval', buffer_limit=1)
@dataclass(frozen=True)
class AsksForApproval(perennial.Signal[Approval]):
    order: str


@perennial.signal('asks_for_a_text', buffer_limit=1)
@dataclass(frozen=True)
class AsksForAText(perennial.Signal[str]):
    order: str


def _flow_with(signal: type[perennial.AnySignal]) -> perennial.DurableFunction[int, int, Any]:
    @perennial.durable_function('replies', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(signal,))
    async def replies(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        return perennial.Ok(value)

    return replies


def test_a_reply_type_with_no_wire_form_is_type_cannot_cross_wire() -> None:
    ((code, detail),) = _host_problems(perennial.Definitions(workflows=(_flow_with(AsksForApproval),)))
    assert code == 'TYPE_CANNOT_CROSS_WIRE'
    assert 'signal:AsksForApproval.reply' in detail and 'Approval' in detail


def test_a_reply_type_with_a_wire_form_is_no_problem() -> None:
    assert _host_problems(perennial.Definitions(workflows=(_flow_with(AsksForAText),))) == []


# --- a model whose fields have aliases


class ReadByAlias(BaseModel):
    order_id: str = Field(alias='orderId')


class ReadByAliasWithDefault(BaseModel):
    order_id: str = Field(default='none', validation_alias=AliasChoices('orderId', 'order'))


class ReadByName(BaseModel):
    model_config = ConfigDict(validate_by_name=True)

    order_id: str = Field(alias='orderId')


class ReadByNameAsAChoice(BaseModel):
    order_id: str = Field(validation_alias=AliasChoices('order_id', 'orderId'))


@pytest.mark.parametrize('model', [ReadByAlias, ReadByAliasWithDefault])
def test_a_model_that_reads_a_field_by_its_alias_only_is_type_cannot_cross_wire(model: type[BaseModel]) -> None:
    encoded = encode_value(model.model_validate({'orderId': 'o-1'}))
    assert isinstance(encoded, perennial.Ok) and encoded.value == b'{"order_id":"o-1"}'
    ((code, detail),) = _host_problems(perennial.Definitions(tasks=(_task_with_input(model),)))
    assert code == 'TYPE_CANNOT_CROSS_WIRE'
    assert '`order_id`' in detail and 'validate_by_name' in detail


@pytest.mark.parametrize('model', [ReadByName, ReadByNameAsAChoice])
def test_a_model_that_reads_a_field_by_its_name_too_comes_back_and_is_no_problem(model: type[BaseModel]) -> None:
    value = model.model_validate({'orderId': 'o-1'})
    encoded = encode_value(value)
    assert isinstance(encoded, perennial.Ok)
    assert decode_bytes(encoded.value, model) == perennial.Ok(value)
    assert _host_problems(perennial.Definitions(tasks=(_task_with_input(model),))) == []


# --- the key field of a run limit


class ModelInput(BaseModel):
    tenant: str


class DictInput(TypedDict):
    tenant: str


@dataclass(frozen=True)
class ClassInput:
    tenant: str


@dataclass(frozen=True)
class OtherInput:
    customer: str


class Colour(enum.Enum):
    RED = 'RED'


@pytest.mark.parametrize('input_type', [ModelInput, DictInput, ClassInput, ClassInput | ModelInput])
# SAFETY: `input_type` is a type expression (a class, a union), and Python 3.13 has no type for those.
def test_a_key_field_that_each_input_has_is_no_problem(input_type: object) -> None:
    task = _task_with_input(input_type, LIMIT.per_key(field='tenant'))
    assert _host_problems(perennial.Definitions(tasks=(task,))) == []


@pytest.mark.parametrize(
    'input_type', [ModelInput, DictInput, ClassInput, ClassInput | ModelInput, str, int, Colour, list[ClassInput]]
)
# SAFETY: `input_type` is a type expression (a class, a union, a generic alias), and Python 3.13 has no type for those.
def test_a_key_field_that_the_input_does_not_have_is_run_limit_key_of_another_input(input_type: object) -> None:
    task = _task_with_input(input_type, LIMIT.per_key(field='account'))
    ((code, detail),) = _host_problems(perennial.Definitions(tasks=(task,)))
    assert code == 'RUN_LIMIT_KEY_OF_ANOTHER_INPUT'
    assert '`account`' in detail


def test_a_key_field_that_one_form_of_the_input_does_not_have_is_the_same_problem() -> None:
    task = _task_with_input(ClassInput | OtherInput, LIMIT.per_key(field='tenant'))
    ((code, detail),) = _host_problems(perennial.Definitions(tasks=(task,)))
    assert code == 'RUN_LIMIT_KEY_OF_ANOTHER_INPUT'
    assert 'customer' in detail


@pytest.mark.parametrize('input_type', [dict[str, str], Mapping[str, int], Any, object])
# SAFETY: `input_type` is a type expression (a generic alias, `Any`, `object`), and Python 3.13 has no type for those.
def test_the_key_field_of_an_input_with_no_closed_list_of_fields_is_not_judged(input_type: object) -> None:
    task = _task_with_input(input_type, LIMIT.per_key(field='tenant'))
    assert _host_problems(perennial.Definitions(tasks=(task,))) == []


class Priority(enum.IntEnum):
    HIGH = 1


class Share(enum.Enum):
    HALF = 0.5


class OptionalKey(TypedDict):
    tenant: NotRequired[str]


class NoTotal(TypedDict, total=False):
    tenant: str


# SAFETY: `field_type` is a type expression, and Python 3.13 has no type for those.
def _input_with_tenant(field_type: Any) -> type[object]:
    """A record class whose field `tenant` has the type `field_type`."""
    return dataclass(frozen=True)(type('KeyInput', (), {'__annotations__': {'tenant': field_type}, '__module__': __name__}))


@pytest.mark.parametrize(
    'field_type', [str, int, str | int, uuid.UUID, Decimal, datetime, Colour, Priority, Literal['a', 'b', 3], Annotated[str, 'x'], Any]
)
# SAFETY: `field_type` is a type expression, and Python 3.13 has no type for those.
def test_a_key_field_whose_json_form_is_a_text_or_an_integer_is_no_problem(field_type: object) -> None:
    task = _task_with_input(_input_with_tenant(field_type), LIMIT.per_key(field='tenant'))
    assert _host_problems(perennial.Definitions(tasks=(task,))) == []


@pytest.mark.parametrize(
    ('input_type', 'cause'),
    [
        pytest.param(_input_with_tenant(float), 'its type is float', id='float'),
        pytest.param(_input_with_tenant(bool), 'its type is bool', id='bool'),
        pytest.param(_input_with_tenant(ClassInput), 'its type is ClassInput', id='nested-record'),
        pytest.param(_input_with_tenant(list[str]), 'its type is list[str]', id='list'),
        pytest.param(_input_with_tenant(dict[str, str]), 'its type is dict[str, str]', id='mapping'),
        pytest.param(_input_with_tenant(str | None), 'its value can be `None`', id='none'),
        pytest.param(_input_with_tenant(int | float), 'its type is float', id='union-with-a-float'),
        pytest.param(_input_with_tenant(Share), 'its type is float', id='enum-of-floats'),
        pytest.param(OptionalKey, 'the input can leave it out', id='not-required'),
        pytest.param(NoTotal, 'the input can leave it out', id='typed-dict-with-no-total'),
    ],
)
# SAFETY: `input_type` is a type expression, and Python 3.13 has no type for those.
def test_a_key_field_that_gives_no_text_and_no_integer_is_its_own_problem(input_type: object, cause: str) -> None:
    task = _task_with_input(input_type, LIMIT.per_key(field='tenant'))
    ((code, detail),) = _host_problems(perennial.Definitions(tasks=(task,)))
    assert code == 'RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER'
    assert cause in detail


# --- the end hooks of a graph node


@perennial.task('takes_a_number', execution=Execution.SHARED, timeout=SECOND)
async def takes_a_number(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.task('takes_the_end_of_a_step', execution=Execution.SHARED, timeout=SECOND)
async def takes_the_end_of_a_step(attempt: perennial.AsyncAttempt, value: StepEndHookInput[int, int, Any]) -> perennial.TaskResult[None]:
    _ = (attempt, value)
    return perennial.Ok(None)


@perennial.graph('leaf', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1,))
def leaf(g: GraphBuilder, value: int) -> GraphEnd[int]:
    only = g.task('only', takes_a_number, value)
    return g.end(output=only, completes_when=AllOf(only))


def _graph_with(node: str, hook: perennial.Task[Any, Any, Any]) -> perennial.Graph[int, int]:
    @perennial.graph('hooks_of_nodes', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(1, 2))
    def hooks_of_nodes(g: GraphBuilder, value: int) -> GraphEnd[int]:
        hooks = (EndHook.task(hook),)
        only = g.task('step', takes_a_number, value, end_hooks=hooks) if node == 'step' else g.child('child', leaf, value, end_hooks=hooks)
        return g.end(output=only, completes_when=AllOf(only))

    return hooks_of_nodes


def _definitions_with(node: str, hook: perennial.Task[Any, Any, Any]) -> perennial.Definitions:
    return perennial.Definitions(tasks=(takes_a_number, takes_the_end_of_a_step), workflows=(leaf, _graph_with(node, hook)))


@pytest.mark.parametrize('node', ['step', 'child'])
def test_a_node_hook_on_a_task_with_another_input_is_end_hook_input_type_mismatch(node: str) -> None:
    ((code, detail),) = _host_problems(_definitions_with(node, takes_a_number))
    assert code == 'END_HOOK_INPUT_TYPE_MISMATCH'
    assert f"'{node}'" in detail and "'takes_a_number'" in detail and 'StepEndHookInput' in detail


@pytest.mark.parametrize('node', ['step', 'child'])
def test_a_node_hook_on_a_task_that_takes_the_end_of_a_step_is_no_problem(node: str) -> None:
    assert _host_problems(_definitions_with(node, takes_the_end_of_a_step)) == []
