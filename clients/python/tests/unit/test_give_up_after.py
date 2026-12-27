"""`give_up_after` of `create`: sent to the core as whole microseconds; zero is one try and is not refused; a negative
value and one above the 64 bits of the core are refused with `VALUE_OUT_OF_BOUND`."""

from __future__ import annotations

import asyncio
import inspect
from datetime import timedelta
from typing import cast

import pytest

import perennial
from perennial.core.compile import GIVE_UP_AFTER_MAXIMUM_MICROSECONDS, compile_client_inputs, give_up_after_problem

_URL = 'postgresql://postgres@127.0.0.1:55433/gua_never_connected'
_DATABASE = perennial.Database(url=_URL)


def _wire_of(give_up_after: timedelta | None) -> object:
    inputs = compile_client_inputs(
        perennial.Definitions(),
        database=_DATABASE,
        worker=None,
        scheduler=None,
        app_databases=(),
        telemetry=perennial.Telemetry(),
        value_codec=None,
        refuse_sends_and_starts=False,
        give_up_after=give_up_after,
    )
    # SAFETY: `compile_client_inputs` returns a bridge dict whose `config` entry is a JSON object
    config = cast('dict[str, object]', inputs['config'])
    return config['give_up_after_micros']


@pytest.mark.parametrize(
    ('give_up_after', 'microseconds'),
    [
        pytest.param(None, None, id='default_of_the_core'),
        pytest.param(timedelta(0), 0, id='zero_is_one_try'),
        pytest.param(timedelta(milliseconds=1500), 1_500_000, id='whole_milliseconds'),
        pytest.param(timedelta(microseconds=1500), 1500, id='microseconds'),
        pytest.param(
            timedelta(microseconds=GIVE_UP_AFTER_MAXIMUM_MICROSECONDS),
            GIVE_UP_AFTER_MAXIMUM_MICROSECONDS,
            id='the_most',
        ),
    ],
)
def test_give_up_after_goes_to_the_core_as_whole_microseconds(give_up_after: timedelta | None, microseconds: int | None) -> None:
    assert give_up_after_problem(give_up_after) is None
    assert _wire_of(give_up_after) == microseconds


@pytest.mark.parametrize(
    'give_up_after',
    [
        pytest.param(timedelta(milliseconds=-1), id='negative'),
        pytest.param(timedelta(microseconds=-1), id='negative_by_one_microsecond'),
        pytest.param(timedelta(microseconds=GIVE_UP_AFTER_MAXIMUM_MICROSECONDS + 1), id='above_the_most'),
    ],
)
def test_a_give_up_after_that_the_core_cannot_store_is_refused_at_create(give_up_after: timedelta) -> None:
    created = perennial.AsyncPerennial.create(perennial.Definitions(), database=_DATABASE, give_up_after=give_up_after)
    assert isinstance(created, perennial.Err)
    assert isinstance(created.error, perennial.InvalidConfig), created.error
    [problem] = created.error.problems
    assert problem.code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND
    assert problem.subject.text == 'give_up_after'


def test_a_give_up_after_of_zero_is_not_refused_at_create() -> None:
    created = perennial.AsyncPerennial.create(perennial.Definitions(), database=_DATABASE, give_up_after=timedelta(0))
    assert isinstance(created, perennial.Ok), created


def test_the_lost_write_bound_is_a_client_setting_only() -> None:
    """`create` takes `give_up_after`, and `with_give_up_after` gives the app with another one. No call of the app, its
    no-wait form or the blocking forms takes its own."""
    for create in (perennial.AsyncPerennial.create, perennial.Perennial.create):
        assert 'give_up_after' in inspect.signature(create).parameters
    for app in (perennial.AsyncPerennial, perennial.Perennial):
        assert list(inspect.signature(app.with_give_up_after).parameters) == ['self', 'give_up_after']
    for cls in (perennial.AsyncPerennial, perennial.AsyncNoWaitApp, perennial.Perennial, perennial.NoWaitApp):
        for name, member in inspect.getmembers(cls, callable):
            # The two client settings of the bound; every other member is a call or a part of the app.
            if name.startswith('_') or name in ('create', 'with_give_up_after'):
                continue
            assert 'give_up_after' not in inspect.signature(member).parameters, f'{cls.__name__}.{name}'


@pytest.mark.parametrize(
    'give_up_after',
    [
        pytest.param(timedelta(milliseconds=-1), id='negative'),
        pytest.param(timedelta(microseconds=GIVE_UP_AFTER_MAXIMUM_MICROSECONDS + 1), id='above_the_most'),
    ],
)
def test_a_give_up_after_that_the_core_cannot_store_is_refused_at_test_runtime_create(give_up_after: timedelta) -> None:
    created = asyncio.run(
        perennial.TestRuntime.create(perennial.Definitions(), url=_URL, give_up_after=give_up_after)
    )
    assert isinstance(created, perennial.Err)
    assert isinstance(created.error, perennial.InvalidConfig), created.error
    [problem] = created.error.problems
    assert problem.code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND
    assert problem.subject.text == 'give_up_after'
