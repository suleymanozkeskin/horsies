# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportPrivateUsage=false
"""Tests of the palette (package 3): `perennial check` on every mode, the generated blocking form, the plans, the views."""

from __future__ import annotations

import json
import subprocess
import sys
from typing import Final, get_args

import perennial
import pytest
from tests.e2e.generated import make_blocking
from tests.e2e.generated.case import Mode, canonical_json
from tests.e2e.generated.check_inputs import CHECK_INPUTS
from tests.e2e.generated.palette import MODES, palette
from tests.e2e.generated.palette_plan import MIXED_TASK_PLACEMENTS, inline_allowed, plan_of
from tests.e2e.generated.palette_spec import ALL_PALETTE_TASKS, RETRY_SPECS
from tests.e2e.generated.palette_types import BoundSpec, GenError, GenNote, RunSummary, WorkOut
from tests.e2e.generated.program_text import parse_run
from tests.e2e.generated.views import digest_of_bound, value_json, view_of_outcome

ALL_MODES: Final[tuple[Mode, ...]] = get_args(Mode)


@pytest.mark.parametrize('mode', ALL_MODES)
def test_check_passes_on_every_mode_with_no_finding(mode: Mode) -> None:
    result = perennial.check(palette(mode).definitions)
    assert isinstance(result, perennial.Ok), [(p.code, p.subject.text, p.detail) for p in result.error.problems]
    assert result.value.findings == ()
    assert result.value.definitions == len(ALL_PALETTE_TASKS) + 3
    assert result.value.builders_run == 3


def test_the_cli_check_passes_on_the_mixed_palette() -> None:
    done = subprocess.run(
        [sys.executable, '-m', 'perennial.core.cli', 'check', 'tests.e2e.generated.palette:definitions_mixed'],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, f'{done.stdout} {done.stderr}'


def test_the_blocking_form_is_what_the_generator_writes() -> None:
    expected = make_blocking.blocking_text(make_blocking.SOURCE.read_text())
    assert make_blocking.TARGET.read_text() == expected


def test_every_palette_task_has_a_placement_in_every_plan() -> None:
    for mode in ALL_MODES:
        assert set(plan_of(mode).tasks) == set(ALL_PALETTE_TASKS), mode
    assert set(MIXED_TASK_PLACEMENTS) == set(ALL_PALETTE_TASKS)


def test_the_mixed_plan_uses_every_seat_kind_and_both_body_forms() -> None:
    placements = set(MIXED_TASK_PLACEMENTS.values())
    assert {p.execution for p in placements} == {perennial.Execution.ISOLATED, perennial.Execution.SHARED}
    assert {p.blocking for p in placements} == {True, False}


def test_inline_steps_are_allowed_only_where_the_seat_kinds_agree() -> None:
    assert {mode: inline_allowed(plan_of(mode)) for mode in ALL_MODES} == {
        'isolated': False,
        'shared_async': True,
        'shared_thread': True,
        'mixed': False,
    }


def test_the_palette_is_one_object_per_mode() -> None:
    assert all(palette(mode) is palette(mode) for mode in MODES)


def test_the_retry_policies_come_from_the_spec() -> None:
    tasks = palette('shared_async').tasks
    attempts = {
        'gen_task_none': tasks.gen_task_none,
        'gen_task_declared': tasks.gen_task_declared,
        'gen_task_loss': tasks.gen_task_loss,
        'gen_task_exponential': tasks.gen_task_exponential,
        'gen_task_slow': tasks.gen_task_slow,
        'gen_task_fanout': tasks.gen_task_fanout,
    }
    for name, definition in attempts.items():
        spec = RETRY_SPECS[name]  # type: ignore[index]  # SAFETY: `attempts` is keyed by plain texts: the palette task names; `RETRY_SPECS` is keyed by the closed `PaletteTask`
        retry = definition._retry
        assert (1 if retry._kind == 'NONE' else retry._max_attempts) == spec.max_attempts, name


def test_the_check_inputs_hold_programs_that_parse() -> None:
    for run_input in CHECK_INPUTS:
        assert canonical_json(parse_run(run_input.text)) == run_input.text


def test_a_view_of_each_outcome_class_is_in_the_form_of_the_model() -> None:
    assert view_of_outcome(perennial.Completed(WorkOut(path='r.s0'))) == {'class': 'completed'}
    assert view_of_outcome(GenError(error_code='ERR_A', path='r.s0', trail=())) == {'class': 'declared_error', 'code': 'ERR_A'}
    assert view_of_outcome(perennial.NodeNotEnded(node='n1')) == {'class': 'node_not_ended'}


def test_a_value_is_written_in_the_form_of_the_model() -> None:
    assert value_json(WorkOut(path='r.n0')) == {'path': 'r.n0'}
    assert value_json(GenNote(text='p1')) == 'p1'
    summary = RunSummary(path='r', entries=('{"i":0,"s":"sleep"}',))
    assert value_json(summary) == {'path': 'r', 'entries': [{'i': 0, 's': 'sleep'}]}


def test_the_digest_of_bound_inputs_is_canonical_and_absent_without_a_bind() -> None:
    assert digest_of_bound((), (), ()) is None
    text = digest_of_bound(
        (BoundSpec(bound='value', node='n0'), BoundSpec(bound='outcome', node='n1')),
        (WorkOut(path='r.n0'),),
        (perennial.NodeNotEnded(node='n1'),),
    )
    assert text is not None
    assert json.loads(text) == [
        {'bound': 'value', 'node': 'n0', 'value': {'path': 'r.n0'}},
        {'bound': 'outcome', 'node': 'n1', 'view': {'class': 'node_not_ended'}},
    ]
    assert text == json.dumps(json.loads(text), sort_keys=True, separators=(',', ':'))
