# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false, reportPrivateUsage=false
"""The wire codec at its edges and the end of a task body that returns a wrong value.

Rows of the old first-set tests that no test of 0.9.0 asserted: models and unions of records, near-prefix keys,
a lone surrogate at every position, an int read as a float, bools inside containers, the types that
`extract_callable_types` gives when a function has no usable annotation, and the end of a body that does not return
`Ok` or `Err`.
"""

import asyncio
import inspect
import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from collections.abc import Callable
from typing import Any, Literal, Never, cast

import pydantic
import pytest

import perennial
import perennial._core as _core
from perennial import Err, Ok, TaskResult
from perennial.core.codec import check_wire_type, extract_callable_types
from perennial._reasons import PerennialDefect
from tests.codec_support import CodecError, decode_bytes, encode_value
from perennial.core.compile import wrap_task_body

# --- the end of a task body that does not return Ok or Err ---------------------------------------------------------


class _Why(perennial.Error, code='WHY'):
    reason: str


class _KeptOk[T](Ok[T]):  # pyright: ignore[reportGeneralTypeIssues]  # SAFETY: a subclass of `Ok` that the test builds on purpose to check how the body end reads it
    pass


def _core_attempt(end_path: str = 'ENTERED') -> SimpleNamespace:
    """The members of a core attempt that the runner reads. `end_path` is the answer of the core at the return of the body."""
    return SimpleNamespace(
        task_run_id=str(uuid.uuid4()),
        task_name='body_end',
        attempt=1,
        worker_id=None,
        origin=None,
        root_origin=None,
        retention_class_id=1,
        enter_end_path=lambda: end_path,
        end_stop_waits=lambda: None,
    )


def _end_of_async_body(returned: object, end_path: str = 'ENTERED') -> dict[str, object]:  # SAFETY: `returned` is the value that the body returns, of any type; the result is the end record that the runner builds
    async def body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        return returned

    runner, _is_sync = wrap_task_body(cast('Any', SimpleNamespace(_body=body, _input_type=type(None), _ok_type=object)))  # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads stands in for a task definition
    return asyncio.run(runner(_core_attempt(end_path), b'null'))  # pyright: ignore[reportArgumentType]  # SAFETY: a `SimpleNamespace` with the members that the runner reads stands in for the core attempt


def _end_of_blocking_body(returned: object, end_path: str = 'ENTERED') -> dict[str, object]:  # SAFETY: `returned` is the value that the body returns, of any type; the result is the end record that the runner builds
    def body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        return returned

    runner, is_sync = wrap_task_body(cast('Any', SimpleNamespace(_body=body, _input_type=type(None), _ok_type=object)))  # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads stands in for a task definition
    assert is_sync is True
    return runner(_core_attempt(end_path), b'null')  # pyright: ignore[reportArgumentType]  # SAFETY: a `SimpleNamespace` with the members that the runner reads stands in for the core attempt


def _ends_of_a_body_that_raises(raised: BaseException) -> tuple[dict[str, object], dict[str, object]]:  # SAFETY: an end record is a JSON object with values of different types
    """The end records of an `async def` body and of a `def` body that raise `raised`."""

    async def async_body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        raise raised

    def body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        raise raised

    async_task, task = (SimpleNamespace(_body=each, _input_type=type(None), _ok_type=object) for each in (async_body, body))
    async_runner, _ = wrap_task_body(cast('Any', async_task))  # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads stands in for a task definition
    runner, _ = wrap_task_body(cast('Any', task))  # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads stands in for a task definition
    given = cast('Any', _core_attempt())  # SAFETY: a `SimpleNamespace` with the members that the runner reads stands in for the core attempt
    return asyncio.run(async_runner(given, b'null')), runner(given, b'null')


@pytest.mark.parametrize(
    ('raised', 'text'),
    [(SystemExit(3), 'SystemExit: 3'), (KeyboardInterrupt('stop'), 'KeyboardInterrupt: stop')],
    ids=['sys_exit', 'keyboard_interrupt'],
)
def test_a_body_that_asks_the_interpreter_to_end_ends_its_attempt_as_an_unhandled_exception(
    raised: BaseException, text: str
) -> None:
    end = {'kind': 'UNHANDLED', 'message': text}
    assert _ends_of_a_body_that_raises(raised) == (end, end)


@dataclass(frozen=True)
class _LabelThatRaises:
    """A value whose read of `label`, which the encode makes, raises: code of the app that the encode runs."""

    label: str

    def __getattribute__(self, name: str) -> object:  # SAFETY: the signature of `object.__getattribute__`
        if name == 'label':
            raise RuntimeError('the label is gone')
        return object.__getattribute__(self, name)


@pytest.mark.parametrize('blocking', [False, True], ids=['async', 'blocking'])
def test_a_raise_in_the_encode_of_the_returned_value_ends_the_attempt_result_encode_raised(blocking: bool) -> None:
    async def async_body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        return Ok(_LabelThatRaises('a'))

    def body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        return Ok(_LabelThatRaises('a'))

    task = SimpleNamespace(_body=body if blocking else async_body, _input_type=type(None), _ok_type=_LabelThatRaises)
    runner, _ = wrap_task_body(cast('Any', task))  # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads stands in for a task definition
    given = cast('Any', _core_attempt())  # SAFETY: a `SimpleNamespace` with the members that the runner reads stands in for the core attempt
    end = runner(given, b'null') if blocking else asyncio.run(runner(given, b'null'))
    assert end == {'kind': 'ENCODE_RAISED', 'message': 'the encode of the returned value raised RuntimeError: the label is gone'}


def _end_path_that_raises() -> str:
    raise RuntimeError('the end path broke')


@pytest.mark.parametrize('blocking', [False, True], ids=['async', 'blocking'])
def test_a_raise_in_the_wrapper_after_the_body_returned_is_a_defect_of_the_client(blocking: bool) -> None:
    async def async_body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        return Ok(1)

    def body(attempt: object, value: object) -> object:  # SAFETY: the body takes the attempt and the value as the runner passes them: the test does not read them
        return Ok(1)

    task = SimpleNamespace(_body=body if blocking else async_body, _input_type=type(None), _ok_type=int)
    runner, _ = wrap_task_body(cast('Any', task))  # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads stands in for a task definition
    given = cast('Any', _core_attempt())  # SAFETY: a `SimpleNamespace` with the members that the runner reads stands in for the core attempt
    given.enter_end_path = _end_path_that_raises
    end = runner(given, b'null') if blocking else asyncio.run(runner(given, b'null'))
    assert end == {'kind': 'CLIENT_DEFECT', 'message': 'the wrapper after the body returned raised RuntimeError: the end path broke'}


_SECRET = 'secret-marker'


class _NeverEncoded(pydantic.BaseModel):
    @pydantic.model_serializer
    def _write(self) -> dict[str, int]:
        raise AssertionError('the value of a stopped attempt was encoded')


@pytest.mark.parametrize('end_of', [_end_of_async_body, _end_of_blocking_body], ids=['async', 'blocking'])
def test_a_value_that_a_body_returns_after_its_run_was_stopped_is_not_encoded(
    end_of: Callable[[object, str], dict[str, object]],  # SAFETY: `end_of` gives the end record of a body: a JSON object with values of different types
) -> None:
    assert end_of(Ok(_NeverEncoded()), 'ALREADY_STOPPED') == {'kind': 'STOP_REQUESTED'}


@pytest.mark.parametrize('end_of', [_end_of_async_body, _end_of_blocking_body], ids=['async', 'blocking'])
@pytest.mark.parametrize(
    ('returned', 'type_name'),
    [
        pytest.param(5, 'int', id='int'),
        pytest.param(_SECRET, 'str', id='str'),
        pytest.param({'ok': _SECRET}, 'dict', id='dict'),
        pytest.param(None, 'NoneType', id='none'),
        pytest.param(Ok, 'type', id='the_class_ok'),
    ],
)
def test_a_body_that_returns_no_task_result_ends_with_the_code_return_not_a_task_result_naming_the_type_and_never_the_value(
    end_of: Callable[[object], dict[str, object]], returned: object, type_name: str  # SAFETY: `end_of` gives the end record of a body: a JSON object with values of different types; `returned` is the value that the body returns, of any type
) -> None:
    end = end_of(returned)
    assert end == {
        'kind': 'DECLARED_ERROR',
        'error_code': 'RETURN_NOT_A_TASK_RESULT',
        'error_message': f'the body returned {type_name}, not Ok or Err',
        'error_data': None,
    }
    assert _SECRET not in str(end)


@pytest.mark.parametrize('end_of', [_end_of_async_body, _end_of_blocking_body], ids=['async', 'blocking'])
def test_a_body_that_returns_a_declared_error_without_err_ends_as_a_failure_with_the_code_of_the_error(
    end_of: Callable[[object], dict[str, object]],  # SAFETY: `end_of` gives the end record of a body: a JSON object with values of different types
) -> None:
    # A declared error is a failed outcome: the end of 0.9.0 is the returned failed outcome (`_context.pyi`), not a success
    # and not RETURN_NOT_A_TASK_RESULT. It names the class and the code, and never the fields of the error.
    end = end_of(_Why(reason=_SECRET))
    assert end['kind'] == 'FAILED_OUTCOME_RETURNED'
    assert end['call'] == '_Why' and end['outcome'] == '_Why' and end['reason_code'] == 'WHY'
    error_data = end['error_data']
    assert isinstance(error_data, bytes)
    envelope = json.loads(error_data)
    assert envelope['v'] == 1 and envelope['kind'] == 'DECLARED_ERROR' and envelope['code'] == 'WHY'
    assert json.loads(envelope['data_text']) == {'reason': _SECRET}


@pytest.mark.parametrize('end_of', [_end_of_async_body, _end_of_blocking_body], ids=['async', 'blocking'])
def test_a_body_that_returns_a_subclass_of_ok_ends_as_a_success(end_of: Callable[[object], dict[str, object]]) -> None:  # SAFETY: `end_of` gives the end record of a body: a JSON object with values of different types
    kept = _KeptOk(1)
    assert isinstance(kept, Ok) and type(kept) is not Ok
    end = end_of(kept)
    assert end.keys() == {'kind', 'output'} and end['kind'] == 'OK'
    output = end['output']
    assert isinstance(output, _core.EncodedOutput) and output.to_bytes() == b'1'


@pytest.mark.parametrize('end_of', [_end_of_async_body, _end_of_blocking_body], ids=['async', 'blocking'])
def test_a_body_that_returns_stop_requested_ends_with_kind_stop_requested(
    end_of: Callable[[object], dict[str, object]],  # SAFETY: `end_of` gives the end record of a body: a JSON object with values of different types
) -> None:
    stop = perennial.StopRequested(cause=perennial.StopCause.WORKER_DRAINING, requested_at=datetime.now(timezone.utc))
    assert end_of(stop) == {'kind': 'STOP_REQUESTED'}


# --- a pydantic model and a union of record types ------------------------------------------------------------------


class _Address(pydantic.BaseModel):
    city: str
    zip_code: str


class _Person(pydantic.BaseModel):
    name: str
    age: int
    tags: list[str] = []
    address: _Address | None = None


def test_a_pydantic_model_is_written_as_its_fields_and_read_back_equal() -> None:
    person = _Person(name='Ada', age=36, tags=['x', 'y'], address=_Address(city='Berlin', zip_code='10115'))
    encoded = encode_value(person)
    assert encoded == b'{"name":"Ada","age":36,"tags":["x","y"],"address":{"city":"Berlin","zip_code":"10115"}}'
    decoded = decode_bytes(encoded, _Person)
    assert decoded == person
    assert isinstance(decoded, _Person) and isinstance(decoded.address, _Address)
    assert decode_bytes(encode_value(_Person(name='B', age=1)), _Person) == _Person(name='B', age=1)


@dataclass(frozen=True)
class _Cat:
    kind: Literal['cat']
    lives: int


@dataclass(frozen=True)
class _Dog:
    kind: Literal['dog']
    good: bool


class _PCat(pydantic.BaseModel):
    kind: Literal['cat']
    lives: int


class _PDog(pydantic.BaseModel):
    kind: Literal['dog']
    good: bool


@pytest.mark.parametrize(
    ('value', 'union'),
    [
        pytest.param(_Cat('cat', 9), _Cat | _Dog, id='dataclass_cat'),
        pytest.param(_Dog('dog', True), _Cat | _Dog, id='dataclass_dog'),
        pytest.param(_PCat(kind='cat', lives=9), _PCat | _PDog, id='model_cat'),
        pytest.param(_PDog(kind='dog', good=True), _PCat | _PDog, id='model_dog'),
        pytest.param(_Dog('dog', False), _Dog | _Cat, id='dog_first_in_the_union'),
    ],
)
def test_a_union_of_two_record_types_reads_each_value_back_as_its_own_record(value: object, union: object) -> None:  # SAFETY: the parametrized cases give values of different types
    decoded = decode_bytes(encode_value(value), union)
    assert decoded == value
    assert type(decoded) is type(value)


# --- keys that look like reserved keys but are not -----------------------------------------------------------------


def test_a_key_that_only_looks_like_a_reserved_prefix_is_written() -> None:
    value = {'_h_label': 1, 'h__x': 2, '__builtin': 3, 'x__h_y': 4, 'inner': [{'_h_': 5}]}
    encoded = encode_value(value)
    assert encoded == b'{"_h_label":1,"h__x":2,"__builtin":3,"x__h_y":4,"inner":[{"_h_":5}]}'
    assert decode_bytes(encoded, dict[str, Any]) == value


# --- a lone surrogate at every position ----------------------------------------------------------------------------

_LONE = '\ud800'


@dataclass(frozen=True)
class _Holder:
    text: str
    labels: dict[str, int]


@dataclass(frozen=True)
class _Loose:
    anything: Any
    labels: dict[Any, int]
    bare: dict[Any, Any]  # SAFETY: the record declares loose members on purpose: the test pins that a lone surrogate is refused inside them


@pytest.mark.parametrize(
    'value',
    [
        pytest.param(_LONE, id='top'),
        pytest.param(['a', _LONE], id='list_member'),
        pytest.param({'k': _LONE}, id='dict_value'),
        pytest.param({_LONE: 1}, id='dict_key'),
        pytest.param({'a': {'b': [{_LONE: 1}]}}, id='key_nested_in_dict_and_list'),
        pytest.param([{_LONE: 1}], id='key_in_a_list'),
        pytest.param(({_LONE: 1}, 'x'), id='key_in_a_tuple'),
        pytest.param(_Holder(text=_LONE, labels={}), id='record_field'),
        pytest.param(_Holder(text='ok', labels={_LONE: 1}), id='record_field_dict_key'),
        pytest.param(_Loose(anything=_LONE, labels={}, bare={}), id='record_field_of_type_any'),
        pytest.param(_Loose(anything=0, labels={_LONE: 1}, bare={}), id='record_dict_key_of_type_any'),
        pytest.param(_Loose(anything=0, labels={}, bare={_LONE: _LONE}), id='record_bare_dict'),
        pytest.param({chr(0xD800): 1, chr(0xDC00): 2}, id='two_different_surrogate_keys'),
        pytest.param({'ok': 1, _LONE: 2}, id='one_good_key_and_one_surrogate_key'),
        pytest.param((_LONE, 'x'), id='tuple_member'),
        pytest.param({_LONE}, id='set_member'),
        pytest.param(frozenset({_LONE}), id='frozenset_member'),
    ],
)
def test_a_lone_surrogate_is_refused_at_every_position_and_the_refusal_says_so(value: object) -> None:  # SAFETY: the parametrized cases give values of different types
    with pytest.raises(CodecError, match='lone UTF-16 surrogate'):
        encode_value(value)


def _texts_of_the_chain(error: BaseException) -> list[str]:
    texts: list[str] = []
    seen: set[int] = set()
    pending: list[BaseException | None] = [error]
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        texts.extend([str(current), repr(current)])
        pending.extend([current.__cause__, current.__context__])
    return texts


@pytest.mark.parametrize(
    'value',
    [
        pytest.param('secretMARKER\ud800tail', id='string'),
        pytest.param({'secretMARKER\ud800tail': 1}, id='key'),
        pytest.param(['a', {'k': 'secretMARKER\ud800tail'}], id='nested'),
    ],
)
def test_the_refusal_of_a_lone_surrogate_holds_no_part_of_the_input_in_it_or_in_its_chain(value: object) -> None:  # SAFETY: the parametrized cases give values of different types
    with pytest.raises(CodecError) as refused:
        encode_value(value)
    for text in _texts_of_the_chain(refused.value):
        assert 'secretMARKER' not in text and 'tail' not in text, text


def test_an_unsupported_type_and_a_surrogate_key_are_two_refusals_with_their_own_reasons() -> None:
    with pytest.raises(CodecError) as plain:
        encode_value(object())
    with pytest.raises(CodecError) as surrogate:
        encode_value({_LONE: 1})
    assert 'cannot cross the wire' in str(plain.value) and 'surrogate' not in str(plain.value)
    assert 'lone UTF-16 surrogate' in str(surrogate.value) and 'cross the wire' not in str(surrogate.value)
    # The third arm of the old test, bytes that are not UTF-8, is gone: bytes are written as base64 text.
    assert decode_bytes(encode_value(b'\xff\x00'), bytes) == b'\xff\x00'


# --- numbers and bools ---------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Reading:
    value: float
    series: list[float]


def test_a_json_integer_is_read_as_the_float_of_the_same_value() -> None:
    for text, expected in [(b'5', 5.0), (b'-3', -3.0), (b'0', 0.0), (b'2.5', 2.5)]:
        decoded = decode_bytes(text, float)
        assert decoded == expected and type(decoded) is float
    record = decode_bytes(b'{"value":7,"series":[1,2.5,-4]}', _Reading)
    assert record == _Reading(value=7.0, series=[1.0, 2.5, -4.0])
    assert type(record.value) is float and all(type(item) is float for item in record.series)  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: `record` is the result of `decode_bytes`, which the checker does not narrow to `_Reading`


def test_a_bool_is_not_read_as_a_float() -> None:
    with pytest.raises(CodecError, match='expected float, got bool'):
        decode_bytes(b'true', float)


@dataclass(frozen=True)
class _Flags:
    on: bool
    marks: list[bool]
    by_name: dict[str, bool]


def test_a_bool_inside_a_list_a_dict_and_a_record_is_written_and_read_back_as_a_bool() -> None:
    assert encode_value([True, False]) == b'[true,false]'
    assert encode_value({'flag': True}) == b'{"flag":true}'
    for text, tp in [(b'[true,false]', list[bool]), (b'{"flag":true}', dict[str, bool])]:
        decoded = decode_bytes(text, tp)
        values = list(decoded.values()) if isinstance(decoded, dict) else list(cast('list[bool]', decoded))  # SAFETY: the isinstance above proves that a decoded list holds booleans
        assert all(type(item) is bool for item in values)
    flags = _Flags(on=True, marks=[False, True], by_name={'a': True, 'b': False})
    assert encode_value(flags) == b'{"on":true,"marks":[false,true],"by_name":{"a":true,"b":false}}'
    assert decode_bytes(encode_value(flags), _Flags) == flags


def test_an_int_inside_a_list_of_bools_is_refused() -> None:
    with pytest.raises(CodecError, match='expected bool, got int'):
        decode_bytes(b'[1,0]', list[bool])
    with pytest.raises(CodecError, match='expected bool, got int'):
        decode_bytes(b'{"a":1}', dict[str, bool])


# --- the types that a function gives when its annotations are not usable -------------------------------------------


def _no_return_annotation(attempt: object, value: int):  # noqa: ANN202 -- the missing annotation is what the test declares  # pyright: ignore[reportMissingParameterType, reportUnknownParameterType]  # SAFETY: the function has no return annotation on purpose: the test pins how the decorator reads that
    return None


def _returns_none(attempt: object, value: int) -> None:  # SAFETY: the body takes the attempt as the runner passes it: the test does not read it
    return None


def _returns_int(attempt: object, value: int) -> int:  # SAFETY: the body takes the attempt as the runner passes it: the test does not read it
    return value


def _returns_optional_int(attempt: object, value: int) -> int | None:  # SAFETY: the body takes the attempt as the runner passes it: the test does not read it
    return value


@pytest.mark.parametrize(
    'function',
    [_returns_none, _returns_int, _returns_optional_int, _no_return_annotation],
    ids=['none', 'int', 'int_or_none', 'no_annotation'],
)
def test_a_return_annotation_that_is_no_result_type_gives_the_default_ok_type(function: Callable[..., object]) -> None:
    assert extract_callable_types(function) == (int, object, Never, False)


def _unresolved_input_with_a_result(  # pyright: ignore[reportUnusedFunction]  # SAFETY: the annotation `Missing` names no class on purpose: the test pins how the decorator reads an unresolved input type
    attempt: object,  # SAFETY: the body takes the attempt as the runner passes it: the test does not read it
    value: int,
    other: 'Missing',  # pyright: ignore[reportUndefinedVariable, reportUnknownParameterType]  # noqa: F821  # SAFETY: the annotation `Missing` names no class on purpose: the test pins how the decorator reads an unresolved input type
) -> TaskResult[int]:
    return Ok(value)


def _unresolved_input_without_a_return(attempt: object, value: 'Missing'):  # noqa: ANN202 -- the missing annotation is what the test declares  # pyright: ignore[reportUndefinedVariable, reportMissingParameterType, reportUnknownParameterType]  # noqa: F821  # SAFETY: the function has no return annotation on purpose: the test pins how the decorator reads that
    return None


def test_a_function_whose_hints_do_not_resolve_still_gives_its_types_from_its_annotations() -> None:
    # `typing.get_type_hints` fails on the name that is not defined; the annotations of the function are read instead.
    in_tp, ok_tp, err_tp, is_async = extract_callable_types(_unresolved_input_with_a_result)
    assert (in_tp, ok_tp, is_async) == (int, int, False)
    assert err_tp is Never


def test_a_function_with_no_usable_hint_and_no_return_annotation_gives_the_default_ok_type() -> None:
    in_tp, ok_tp, err_tp, is_async = extract_callable_types(_unresolved_input_without_a_return)
    assert (ok_tp, err_tp, is_async) == (object, Never, False)
    assert in_tp == 'Missing'  # the name stays text; the check of the wire type refuses it (see below)


class _NoSignature:
    """A callable whose signature `inspect` cannot read."""

    __signature__ = 'not a signature'

    def __call__(self) -> None:
        return None


def test_a_callable_that_cannot_be_inspected_gives_the_defaults_and_does_not_raise() -> None:
    with pytest.raises(ValueError):
        inspect.signature(_NoSignature())
    assert extract_callable_types(_NoSignature()) == (object, object, Never, False)
    assert extract_callable_types(max) == (object, object, Never, False)


# --- a type that does not resolve is refused, never read as plain JSON --------------------------------------------


def test_a_type_that_does_not_resolve_is_refused_by_name_at_the_definition() -> None:
    problems = check_wire_type('NotDefinedHere', subject='task t.input')
    assert problems == [('task t.input', "type 'NotDefinedHere' cannot cross the wire")]


def test_a_task_whose_input_type_does_not_resolve_makes_the_configuration_invalid_and_names_the_type() -> None:
    @perennial.task(
        't_unresolved',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
    )
    async def task(attempt: perennial.AsyncAttempt, value: 'NotDefinedHere') -> TaskResult[int]:  # pyright: ignore[reportUndefinedVariable, reportUnknownParameterType]  # noqa: F821  # SAFETY: the annotation `NotDefinedHere` names no class on purpose: the test pins how the decorator reads an unresolved input type
        return Ok(1)

    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(task,)), database=perennial.Database(url='postgresql://u@h/d')
    )
    assert isinstance(created, Err) and isinstance(created.error, perennial.InvalidConfig)
    problems = [(p.code, p.subject.text, p.detail) for p in created.error.problems]
    assert problems == [
        (
            perennial.CheckProblemCode.TYPE_CANNOT_CROSS_WIRE,
            'task t_unresolved',
            "task t_unresolved.input: type 'NotDefinedHere' cannot cross the wire",
        )
    ]


def test_a_read_with_a_type_that_does_not_resolve_fails_and_does_not_fall_back_to_plain_json() -> None:
    with pytest.raises(PerennialDefect, match="unsupported target type 'NotDefinedHere'"):
        decode_bytes(b'"2026-01-01"', cast('Any', 'NotDefinedHere'))  # SAFETY: a text that names no class stands in for a type, on purpose
