# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The public surface (names that are gone, keyword-only calls, extras of the package) and the reader of the metric
catalog snapshot."""

from __future__ import annotations

import inspect
import tomllib
from collections.abc import Callable
from pathlib import Path

import pytest

import perennial
from tests.deploy_checks import CATALOG_SNAPSHOT, ClosedValues, DeclaredNames, load_catalog

_PYPROJECT = Path(__file__).resolve().parents[2] / 'pyproject.toml'


@pytest.mark.parametrize(
    'name',
    [
        'rerun_task_in_async',
        'rerun_with_trace',
        'rerun_with_trace_async',
        'RerunOutcome',
        'RerunKeyReplay',
        'TransactionNotUsable',
        'RerunInIdMintRefused',
    ],
)
def test_a_name_of_the_removed_rerun_surface_is_not_exported(name: str) -> None:
    assert name not in vars(perennial)
    assert name not in perennial.__all__


@pytest.mark.parametrize(
    'call',
    [
        pytest.param(perennial.AsyncNoWaitApp.send, id='send'),
        pytest.param(perennial.AsyncNoWaitApp.send_keyed, id='send_keyed'),
        pytest.param(perennial.AsyncNoWaitApp.start, id='start'),
        pytest.param(perennial.AsyncNoWaitApp.start_keyed, id='start_keyed'),
    ],
)
def test_every_argument_after_the_input_of_a_send_or_a_start_is_keyword_only(call: Callable[..., object]) -> None:
    parameters = list(inspect.signature(call).parameters.values())
    after_input = parameters[3:]
    assert after_input, call
    assert all(p.kind is inspect.Parameter.KEYWORD_ONLY for p in after_input), [(p.name, p.kind) for p in after_input]


@pytest.mark.asyncio
async def test_a_positional_priority_on_a_send_is_a_type_error() -> None:
    from tests.flow_support import Num, ok_task

    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,)), database=perennial.Database(url='postgresql://h/d')
    )
    assert isinstance(created, perennial.Ok)
    with pytest.raises(TypeError):
        await created.value.send(ok_task, Num(n=1), 5)  # pyright: ignore[reportCallIssue]  # SAFETY: the call has one argument too many, on purpose


def test_the_package_extras_pin_the_psycopg_build_of_each_extra() -> None:
    extras = tomllib.loads(_PYPROJECT.read_text())['project']['optional-dependencies']
    assert [line for line in extras['pg-binary'] if line.startswith('psycopg[binary]')]
    assert [line for line in extras['pg-c'] if line.startswith('psycopg[c]')]


# --- the metric catalog snapshot ---------------------------------------------------------------------------------


def test_the_catalog_names_the_labels_of_a_counter_in_the_order_of_its_block_and_splits_closed_from_open_labels() -> None:
    attempts = load_catalog()['perennial_task_attempts_total']
    assert list(attempts.labels) == ['task', 'execution', 'outcome', 'error_code']
    assert isinstance(attempts.labels['task'], DeclaredNames)
    execution = attempts.labels['execution']
    assert isinstance(execution, ClosedValues)
    assert execution.values == {'ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD'}


def test_a_histogram_of_the_catalog_has_its_bucket_sum_and_count_series_and_only_the_bucket_has_le() -> None:
    catalog = load_catalog()
    base = 'perennial_task_run_duration_seconds'
    assert base not in catalog
    assert set(catalog[base + '_bucket'].labels) - set(catalog[base + '_sum'].labels) == {'le'}
    assert catalog[base + '_sum'].labels == catalog[base + '_count'].labels


def test_the_committed_snapshot_names_every_metric_once() -> None:
    blocks = [line for line in CATALOG_SNAPSHOT.read_text().splitlines() if line and not line.startswith(' ')]
    names = [
        line.split(': ', 1)[1].strip()
        for line in CATALOG_SNAPSHOT.read_text().splitlines()
        if line.startswith('  prometheus: ')
    ]
    assert len(blocks) == len(names) == len(set(names))
