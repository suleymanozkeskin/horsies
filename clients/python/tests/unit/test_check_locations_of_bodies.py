"""A problem that the client finds carries the line of the source that the author has to change: the call in a body, the
line of a builder that raises, the node of a graph, the definition of a type. The core gives the location back with the
problem, so the cases on `perennial.check` need the extension of this tree; the others read what the client hands over."""

from __future__ import annotations

import sys
import time
from datetime import timedelta
from importlib import util
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple

import pytest

import perennial
from perennial import AllOf, EndHook, Execution, GraphBuilder, GraphEnd
from perennial.core.client_checks import run_client_checks

SECOND = timedelta(seconds=1)
THIS_FILE = Path(__file__)


def _place(mark: str) -> tuple[str, int, int]:
    """The file, the line and the column of the text that stands before the comment `# <mark>` of this file."""
    for number, line in enumerate(THIS_FILE.read_text(encoding='utf-8').splitlines(), start=1):
        if line.endswith(f'# {mark}'):
            code = line.split('  # ')[0]
            start = code.index('ctx.') if 'ctx.' in code else len(code) - len(code.lstrip())
            return THIS_FILE.resolve().relative_to(Path.cwd().resolve()).as_posix(), number, start + 1
    raise AssertionError(f'no line of this file ends with `# {mark}`')


def _sites(definitions: perennial.Definitions) -> dict[str, tuple[str, int, int] | None]:
    """The file, the line and the column of each problem that the client finds, by its code."""
    found: dict[str, tuple[str, int, int] | None] = {}
    for problem in run_client_checks(definitions).host_problems:
        site = problem['site']
        if site is None:
            found[str(problem['code'])] = None
            continue
        file, line, column = site['file'], site['line'], site['column']
        assert isinstance(file, str) and isinstance(line, int) and isinstance(column, int), site
        found[str(problem['code'])] = (file, line, column)
    return found


@perennial.task('locations_step', execution=Execution.SHARED, timeout=SECOND)
async def step(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.task('locations_unlisted', execution=Execution.SHARED, timeout=SECOND)
async def unlisted(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


STEPS = (step,)


@perennial.durable_function('locations_flow', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE)
async def flow(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    started = time.time()  # reads the clock
    é = 1; done = await ctx.run_step(step, value + é)  # fmt: skip  # names its task
    for each in STEPS:
        done = await ctx.run_step(each, value)  # names no task
    try:
        done = await ctx.run_step(step, value)
    except BaseException:  # swallows the suspend
        raise
    return perennial.Ok(int(started) + (done.value if isinstance(done, perennial.Completed) else 0))


def test_a_finding_in_a_durable_body_is_at_its_line() -> None:
    found = _sites(perennial.Definitions(tasks=(step,), workflows=(flow,)))
    file, line, _ = _place('reads the clock')
    assert found['DURABLE_BODY_READS_CLOCK'] == (file, line, 15)
    assert found['DURABLE_BODY_SWALLOWS_SUSPEND'] == _place('swallows the suspend')
    assert found['WAIT_TARGETS_NOT_DECLARED'] == _place('names no task')


def test_a_step_call_is_handed_over_with_its_line_and_a_column_in_characters() -> None:
    (scan,) = run_client_checks(perennial.Definitions(tasks=(step,), workflows=(flow,))).body_scans
    file, line, column = _place('names its task')
    assert scan['step_call_sites'][0] == {'file': file, 'line': line, 'column': column}
    assert len(scan['step_call_sites']) == len(scan['step_calls'])


# --- graphs


@perennial.graph('locations_graph', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(0, 1))
def graph(g: GraphBuilder, value: int) -> GraphEnd[int]:
    if value == 0:
        raise ValueError('no work')  # raises
    node = g.task(  # makes the node
        'only', step, value, end_hooks=(EndHook.task(unlisted),),
    )
    return g.end(output=node, completes_when=AllOf(node))


def test_a_builder_that_raises_is_named_at_the_line_that_raises_and_a_node_at_the_call_that_makes_it() -> None:
    found = _sites(perennial.Definitions(tasks=(step, unlisted), workflows=(graph,)))
    assert found['GRAPH_BUILDER_RAISED_ON_CHECK_INPUT'] == _place('raises')
    file, line, _ = _place('makes the node')
    assert found['END_HOOK_INPUT_TYPE_MISMATCH'] == (file, line, 12)


# --- definitions and bodies


class NoWireForm(NamedTuple):
    value: int


@perennial.task('locations_no_wire_form', execution=Execution.SHARED, timeout=SECOND)  # declares the type
async def no_wire_form(attempt: perennial.AsyncAttempt, value: NoWireForm) -> perennial.TaskResult[int]:
    _ = await attempt.app.send(no_wire_form, value)  # drops an outcome
    return perennial.Ok(value.value)


def test_a_type_with_no_wire_form_is_at_its_definition_and_a_dropped_outcome_at_its_line() -> None:
    found = _sites(perennial.Definitions(tasks=(no_wire_form,)))
    assert found['TYPE_CANNOT_CROSS_WIRE'] == _place('declares the type')
    assert found['OUTCOME_DISCARDED_WITHOUT_IGNORE'] == _place('drops an outcome')


# --- the public answer


def _location(definitions: perennial.Definitions, code: perennial.CheckProblemCode) -> tuple[str, int, int]:
    answer = perennial.check(definitions)
    assert isinstance(answer, perennial.Err), answer
    location = next(problem.location for problem in answer.error.problems if problem.code is code)
    assert isinstance(location, perennial.SourceLocation), location
    return location.file, location.line, location.column


@perennial.durable_function('locations_unlisted_step', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE)
async def calls_an_unlisted_task(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    perennial.ignore(await ctx.run_step(unlisted, value))  # calls the unlisted task
    return perennial.Ok(value)


def test_check_gives_the_line_of_a_call() -> None:
    not_declared = _location(perennial.Definitions(tasks=(step,), workflows=(flow,)), perennial.CheckProblemCode.WAIT_TARGETS_NOT_DECLARED)
    assert not_declared == _place('names no task')
    not_listed = _location(
        perennial.Definitions(tasks=(step,), workflows=(calls_an_unlisted_task,)), perennial.CheckProblemCode.STEP_CALL_NOT_IN_DEFINITIONS
    )
    assert not_listed == _place('calls the unlisted task')


# --- the site of a definition


def _load(path: Path, name: str, source: bytes, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    path.write_bytes(source)
    spec = util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    return module


# SAFETY: the site of a definition is a private member; the test reads it to pin what the client captures.
def _site_of(definition: Any) -> object:
    return definition._site


def test_a_module_of_the_app_whose_name_starts_with_perennial_has_the_sites_of_its_definitions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = b"import perennial\n\nQ = perennial.Queue('q', priority=1)\n"
    module = _load(tmp_path / 'perennial_tasks.py', 'perennial_tasks', source, monkeypatch)
    assert _site_of(module.Q) == (str(tmp_path / 'perennial_tasks.py'), 3, 5)


def test_a_module_in_another_encoding_can_declare_a_task(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = (
        '# -*- coding: latin-1 -*-\nfrom datetime import timedelta\nimport perennial\n\nif True:\n'
        "    @perennial.task('caf\u00e9', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=1))\n"
        '    async def work(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:\n'
        '        return perennial.Ok(value)\n'
    ).encode('latin-1')
    module = _load(tmp_path / 'latin_tasks.py', 'latin_tasks', source, monkeypatch)
    assert _site_of(module.work) == (str(tmp_path / 'latin_tasks.py'), 6, 5)
