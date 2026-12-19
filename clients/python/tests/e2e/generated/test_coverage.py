# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tests of the coverage mapping (package 11): a hand-written case maps to its exact cells, a cell that no case reaches is
listed, and the values of the mapping are values of the real catalog."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    Case,
    Durable,
    OnFailContinue,
    ReturnOk,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    Work,
)
from tests.e2e.generated.case_runner import CaseObserved, run_case
from tests.e2e.generated.coverage import (
    PRODUCIBLE,
    CaseCoverage,
    CatalogReadError,
    build_report,
    child_end_of,
    coverage_gaps,
    exercised,
    load_catalog,
    record_of,
    retry_values,
)
from tests.e2e.generated.palette_spec import CRASH_POINTS

MINI_CATALOG = """
[dimensions.edge.values]
"durable>task" = "x"
"graph>task" = "x"
[dimensions.child_end.values]
completed = "x"
declared_error = "x"
[dimensions.placement.values]
durable_step = "x"
graph_node = "x"
[dimensions.retry.values]
on_declared = "x"
exhausted = "x"
[dimensions.mode.values]
isolated = "x"
mixed = "x"
[dimensions.work.values]
durable_wake_up = "x"
graph_wake_up = "x"
[dimensions.key.values]
replay = "x"
[dimensions.fault.values]
crash_points = "x"

[[rules]]
id = "compose_end"
dims = ["edge", "child_end"]
cells = ["durable>task|completed", "durable>task|declared_error", "graph>task|completed"]

[[rules]]
id = "retry_where"
dims = ["placement", "retry"]
cells = ["durable_step|on_declared", "durable_step|exhausted"]

[[rules]]
id = "mode_work"
dims = ["mode", "work"]
cells = ["isolated|durable_wake_up", "isolated|graph_wake_up", "mixed|durable_wake_up"]

[[rules]]
id = "key_where"
dims = ["key", "placement"]
cells = ["replay|durable_step"]

[[xcells]]
id = "x:retry_in_a_durable"
needs = { edge = ["durable>task"], retry = ["on_declared"], mode = ["isolated"] }

[[xcells]]
id = "x:retry_and_crash"
needs = { retry = ["on_declared"], fault = ["crash_points"] }
"""

WORK = Work('r.s0', 'gen_task_declared', (ScriptDeclaredError('ERR_A'), ScriptOk()))
CASE = Case(
    GEN_VERSION,
    '00000000000000aa',
    'test_runtime',
    'isolated',
    Durable('r', 1, (RunStep('queued', WORK, OnFailContinue()),), ReturnOk()),
    (),
    (),
)


def _observation() -> dict[str, Any]:
    """What a run of CASE shows: the step fails with ERR_A once and completes on attempt 2."""
    return {
        'faults': [],
        'events': [],
        'runs': {
            'r': {
                'form': 'durable',
                'end': {'end': 'COMPLETED', 'value': {}},
                'history': [],
                'steps': [{'event': 'StepEnded', 'kind': 'TASK', 'number': 1}],
            }
        },
        'works': {
            'r.s0': {
                'end': {'end': 'COMPLETED', 'value': {'path': 'r.s0'}},
                'view': {'class': 'completed'},
                'attempts': [{'n': 1, 'end': 'failed', 'error_code': 'ERR_A'}, {'n': 2, 'end': 'completed'}],
            }
        },
    }


def _catalog(tmp_path: Path):  # noqa: ANN202
    path = tmp_path / 'catalog.toml'
    path.write_text(MINI_CATALOG, encoding='utf-8')
    return load_catalog(path)


def test_a_hand_written_case_maps_to_exactly_its_cells(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    reached = exercised(CASE, _observation()).cells(catalog)
    assert reached == {
        'compose_end:durable>task|completed',
        'retry_where:durable_step|on_declared',
        'mode_work:isolated|durable_wake_up',
        'x:retry_in_a_durable',
    }


def test_a_declared_error_of_an_attempt_is_not_a_declared_error_end_of_the_step(tmp_path: Path) -> None:
    reached = exercised(CASE, _observation()).cells(_catalog(tmp_path))
    assert 'compose_end:durable>task|declared_error' not in reached


def test_two_halves_in_two_sites_do_not_reach_a_rule_cell(tmp_path: Path) -> None:
    """`durable_step` is true at one step and `on_declared` at another (an inline step): no site holds both."""
    plain = Work('r.s0', 'gen_task_none', (ScriptOk(),))
    retried = Work('r.s1', 'gen_task_declared', (ScriptDeclaredError('ERR_A'), ScriptOk()))
    case = Case(
        GEN_VERSION,
        '00000000000000bb',
        'test_runtime',
        'shared_async',
        Durable('r', 1, (RunStep('queued', plain, OnFailContinue()), RunStep('inline', retried, OnFailContinue())), ReturnOk()),
        (),
        (),
    )
    observation = _observation()
    observation['works'] = {
        'r.s0': {'end': {'end': 'COMPLETED', 'value': {}}, 'view': {'class': 'completed'}, 'attempts': [{'n': 1, 'end': 'completed'}]},
        'r.s1': _observation()['works']['r.s0'],
    }
    done = exercised(case, observation)
    assert ('placement', 'durable_step') in done.values() and ('retry', 'on_declared') in done.values()
    assert 'retry_where:durable_step|on_declared' not in done.cells(_catalog(tmp_path))


def test_a_failed_step_ends_declared_error_and_shows_no_retry(tmp_path: Path) -> None:
    observation = _observation()
    observation['works']['r.s0']['attempts'] = [{'n': 1, 'end': 'failed', 'error_code': 'ERR_A'}]
    observation['works']['r.s0']['end'] = {'end': 'FAILED', 'view': {'class': 'declared_error', 'code': 'ERR_A'}}
    observation['works']['r.s0']['view'] = {'class': 'declared_error', 'code': 'ERR_A'}
    reached = exercised(CASE, observation).cells(_catalog(tmp_path))
    assert 'compose_end:durable>task|declared_error' in reached
    assert 'retry_where:durable_step|on_declared' not in reached


def test_a_higher_order_cell_is_reached_by_the_union_of_the_sites(tmp_path: Path) -> None:
    observation = _observation()
    observation['faults'] = [{'point': 'BEFORE_END_COMMIT', 'armed_at_step': 3, 'fired_at_step': 5, 'superseded': False}]
    reached = exercised(CASE, observation).cells(_catalog(tmp_path))
    assert 'x:retry_and_crash' in reached


def test_a_cell_that_no_case_reached_is_listed_and_a_cell_the_grammar_cannot_make_is_listed_apart(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    record = record_of(1, CASE, _observation(), catalog)
    gaps = coverage_gaps(catalog, build_report([record]))
    assert set(gaps.unreached) == {
        'compose_end:durable>task|declared_error',
        'compose_end:graph>task|completed',
        'retry_where:durable_step|exhausted',
        'mode_work:isolated|graph_wake_up',
        'mode_work:mixed|durable_wake_up',
        'x:retry_and_crash',
    }
    assert [(g.cell, g.missing) for g in gaps.grammar] == [('key_where:replay|durable_step', (('key', 'replay'),))]


def test_every_crash_point_that_no_case_fired_is_listed() -> None:
    fired = CaseCoverage(1, True, '', (), (), ('AFTER_SEND_COMMIT', 'BEFORE_END_COMMIT'), ('BEFORE_END_COMMIT',))
    gaps = coverage_gaps(load_catalog_for_gaps(), build_report([fired]))
    assert gaps.crash_points_unfired == tuple(p for p in CRASH_POINTS if p != 'BEFORE_END_COMMIT')
    assert gaps.crash_points_unarmed == tuple(p for p in CRASH_POINTS if p not in {'AFTER_SEND_COMMIT', 'BEFORE_END_COMMIT'})


def load_catalog_for_gaps():  # noqa: ANN201
    from tests.e2e.generated.coverage import Catalog

    return Catalog({}, ())


def test_a_case_that_was_not_observed_counts_for_no_value() -> None:
    report = build_report([CaseCoverage(7, False, 'grid', (), (), (), ())])
    assert (report.seeds, report.observed, report.not_observed) == (1, 0, ((7, 'grid'),))
    assert report.value_cases == {}


def test_a_catalog_cell_with_a_value_that_is_not_in_its_dimension_is_refused(tmp_path: Path) -> None:
    path = tmp_path / 'bad.toml'
    path.write_text(MINI_CATALOG.replace('"durable>task|completed"', '"durable>task|nonsense"'), encoding='utf-8')
    with pytest.raises(CatalogReadError):
        load_catalog(path)


def test_retry_values_read_the_attempts() -> None:
    declared = [{'n': 1, 'end': 'failed'}, {'n': 2, 'end': 'completed'}]
    assert retry_values('gen_task_declared', declared) == {'on_declared'}
    assert retry_values('gen_task_none', [{'n': 1, 'end': 'completed'}]) == {'none'}
    all_failed = [{'n': n, 'end': 'failed'} for n in (1, 2, 3)]
    assert retry_values('gen_task_declared', all_failed) == {'exhausted'}
    assert retry_values('gen_task_exponential', [*all_failed[:2], {'n': 3, 'end': 'completed'}]) == {'on_declared', 'exponential'}
    lost = [{'n': 1, 'end': 'ended_by_horsies', 'code': 'ATTEMPT_LOST_WITH_WORKER'}, {'n': 2, 'end': 'completed'}]
    assert retry_values('gen_task_loss', lost) == {'on_loss'}
    unhandled = [{'n': 1, 'end': 'ended_by_horsies', 'code': 'UNHANDLED_EXCEPTION'}, {'n': 2, 'end': 'completed'}]
    assert retry_values('gen_task_loss', unhandled) == frozenset()


def test_child_end_of_names_each_end() -> None:
    assert child_end_of({'end': 'COMPLETED'}) == 'completed'
    assert child_end_of({'end': 'CANCELLED', 'cause': 'parent_ended'}) == 'cancelled'
    assert child_end_of({'end': 'FAILED', 'view': {'class': 'declared_error'}}) == 'declared_error'
    assert child_end_of({'end': 'FAILED', 'view': {'class': 'outcome_returned'}}) == 'system_failure'
    assert child_end_of({'end': 'FAILED', 'view': {'class': 'end_join_not_met'}}) == 'end_join_not_met'
    assert child_end_of({'end': 'OPEN'}) is None


def _real_catalog_path() -> Path | None:
    named = os.environ.get('HORSIES_E2E_CATALOG')
    if named:
        return Path(named)
    guess = Path(__file__).resolve().parents[7] / 'roadmap/durable-execution/redesign/e2e/catalog.toml'
    return guess if guess.is_file() else None


def test_every_producible_value_is_a_value_of_the_real_catalog() -> None:
    path = _real_catalog_path()
    if path is None:
        pytest.skip('no catalog file: set HORSIES_E2E_CATALOG')
    catalog = load_catalog(path)
    for dimension, values in PRODUCIBLE.items():
        assert values <= catalog.dimensions[dimension], (dimension, values - catalog.dimensions[dimension])


@pytest.mark.asyncio
async def test_the_hand_written_case_run_for_real_reaches_the_same_cells(tmp_path: Path) -> None:
    ran = await run_case(CASE)
    assert isinstance(ran, CaseObserved), ran
    catalog = _catalog(tmp_path)
    reached = exercised(CASE, ran.observation).cells(catalog)
    assert 'compose_end:durable>task|completed' in reached
    assert 'retry_where:durable_step|on_declared' in reached
    assert 'mode_work:isolated|durable_wake_up' in reached
