"""Typing tests: strict pyright on `perennial/`, the v10 programs and the v10 negative cases, plus async/blocking signature parity."""

from __future__ import annotations

import inspect
import json
import pathlib
import re
import subprocess
import sys
from collections.abc import Callable
from typing import Final, NotRequired, TypedDict

import pytest

import perennial
import perennial._app as _app
import perennial._blocking as _blocking

from tests.spec_paths import SPEC_ROOT as _SPEC_ROOT

_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]


def _pyright_config(tmp_path: pathlib.Path) -> pathlib.Path:
    """A project configuration that checks the v10 programs and tests against the real client (not the stubs)."""
    config = tmp_path / 'v10-pyright.json'
    def rel(target: pathlib.Path) -> str:
        return str(pathlib.Path(target).relative_to(tmp_path, walk_up=True))
    programs = _SPEC_ROOT / 'programs' / 'python'
    config.write_text(
        json.dumps(
            {
                'include': [rel(programs), rel(_SPEC_ROOT / 'tests' / 'python')],
                'exclude': [rel(_SPEC_ROOT / 'tests' / 'python' / 'negative')],
                'extraPaths': [
                    rel(_PY_CLIENT_DIR),
                    rel(programs / '_third_party'),
                    rel(programs / 'acme_billing' / 'src'),
                    rel(_SPEC_ROOT / 'tests' / 'python'),
                ],
                'pythonVersion': '3.13',
                'typeCheckingMode': 'strict',
                'reportUnusedCallResult': 'error',
                'reportUnusedCoroutine': 'error',
                'reportMissingModuleSource': 'none',
            }
        ),
        encoding='utf-8',
    )
    return config


def test_strict_pyright_on_the_package_and_the_programs(tmp_path: pathlib.Path) -> None:
    """Strict pyright gives 0 errors on `perennial` and on the v10 programs and test files, checked against the real client."""
    pyright_bin = pathlib.Path(sys.executable).parent / 'pyright'
    assert pyright_bin.exists(), f'pyright not found at {pyright_bin}'
    package = subprocess.run(
        [str(pyright_bin), '-p', 'pyproject.toml', 'perennial'],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert package.returncode == 0, f'package pyright failed:\n{package.stdout}\n{package.stderr}'
    tools = subprocess.run(
        [str(pyright_bin), '-p', 'pyproject.toml', 'tools/gen_outcome_types.py', 'tools/app_bodies.py'],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert tools.returncode == 0, f'generator pyright failed:\n{tools.stdout}\n{tools.stderr}'
    programs = subprocess.run(
        [str(pyright_bin), '-p', str(_pyright_config(tmp_path))],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert programs.returncode == 0, f'v10 pyright failed:\n{programs.stdout}\n{programs.stderr}'


# A run read on a step kind that has no run (V31) and on a step whose run is not made yet (V32).
_STEP_RUN_NEGATIVE_CASES = frozenset({'V31', 'V32'})

_NEGATIVE_MARK = re.compile(r'  # pyright: ignore\[([A-Za-z, ]+)\]  # NEG (\w+): (.*)$')


def test_negative_cases_are_refused_by_the_real_client(tmp_path: pathlib.Path) -> None:
    """Each negative case of the v10 model is refused by pyright with the rules that its mark names, and no other line errors."""
    pyright_bin = pathlib.Path(sys.executable).parent / 'pyright'
    source = _SPEC_ROOT / 'tests' / 'python' / 'negative_cases.py'
    cases: dict[int, tuple[str, set[str]]] = {}
    stripped: list[str] = []
    for number, line in enumerate(source.read_text(encoding='utf-8').split('\n'), 1):
        match = _NEGATIVE_MARK.search(line)
        if match is None:
            stripped.append(line)
            continue
        cases[number] = (match.group(2), {rule.strip() for rule in match.group(1).split(',')})
        stripped.append(line[: match.start()] + f'  # NEG {match.group(2)}')
    probe = tmp_path / 'negative_cases.py'
    probe.write_text('\n'.join(stripped).replace('# pyright: reportUnnecessaryTypeIgnoreComment=true', '#'), encoding='utf-8')
    result = subprocess.run(
        [str(pyright_bin), '-p', str(_pyright_config(tmp_path)), '--outputjson', str(probe)],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    found: dict[int, set[str]] = {}
    for item in json.loads(result.stdout)['generalDiagnostics']:
        if item['severity'] == 'error':
            found.setdefault(item['range']['start']['line'] + 1, set()).add(item.get('rule', '?'))
    not_refused = [case_id for number, (case_id, rules) in cases.items() if not rules <= found.get(number, set())]
    unmarked = sorted(number for number in found if number not in cases)
    assert len(cases) >= 80, f'expected at least 80 negative cases, found {len(cases)}'
    case_ids = {case_id for case_id, _ in cases.values()}
    assert _STEP_RUN_NEGATIVE_CASES <= case_ids, f'missing negative cases: {sorted(_STEP_RUN_NEGATIVE_CASES - case_ids)}'
    assert not_refused == [], f'cases that the client does not refuse: {not_refused}'
    assert unmarked == [], f'lines with an error and no mark: {unmarked}'


_RETURNED_MAYBE_PROBE = """\
# pyright: reportUnusedImport=false
from datetime import timedelta

import perennial
from perennial import AlreadySent, AsyncAttempt, Execution, KeyConflict, MaybeKeyedSent, MaybeSent, NotSent, Ok, Sent, TaskResult
from fixtures import KEY, In, Out, pay


@perennial.task("probe", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def probe(attempt: AsyncAttempt, input: In) -> TaskResult[Out]:
    match await attempt.app.{send}:
        case {sent}:
            return Ok(Out(id="sent"))
        case NotSent() as not_sent:
            return not_sent
        case {maybe} as maybe:
            return maybe
"""


class _PyrightDiagnostic(TypedDict):
    """The fields of one `generalDiagnostics` entry of `pyright --outputjson` that these tests read."""

    severity: str
    rule: NotRequired[str]


def _pyright_errors_of_probe(tmp_path: pathlib.Path, source: str) -> list[_PyrightDiagnostic]:
    pyright_bin = pathlib.Path(sys.executable).parent / 'pyright'
    probe = tmp_path / 'returned_maybe_probe.py'
    probe.write_text(source, encoding='utf-8')
    result = subprocess.run(
        [str(pyright_bin), '-p', str(_pyright_config(tmp_path)), '--outputjson', str(probe)],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    diagnostics: list[_PyrightDiagnostic] = json.loads(result.stdout)['generalDiagnostics']
    return [item for item in diagnostics if item['severity'] == 'error']


def test_v29_a_task_body_that_returns_the_maybe_of_an_unkeyed_send_is_refused(tmp_path: pathlib.Path) -> None:
    """The next attempt of a task that returned an unkeyed Maybe would send twice: the result type excludes it."""
    errors = _pyright_errors_of_probe(tmp_path, _RETURNED_MAYBE_PROBE.format(send='send(pay, input)', sent='Sent()', maybe='MaybeSent()'))
    assert [item.get('rule') for item in errors] == ['reportReturnType'], errors


def test_v30_a_task_body_that_returns_the_maybe_of_a_keyed_send_is_accepted(tmp_path: pathlib.Path) -> None:
    """The Maybe of a keyed send is safe to repeat (the same call again), so a task body may return it."""
    errors = _pyright_errors_of_probe(tmp_path, _RETURNED_MAYBE_PROBE.format(
        send='send_keyed(pay, input, key=KEY)', sent='Sent() | AlreadySent() | KeyConflict()', maybe='MaybeKeyedSent()',
    ))
    assert errors == []


_ASYNC_ONLY: Final[dict[type[object], dict[str, str]]] = {
    perennial.AsyncAttempt: {
        'wait_stop_request': 'a blocking wait would hold the thread of the body: that body reads `stop_request()` between its steps',
    },
}
"""The members of an async class that its blocking twin leaves out on purpose, each with the reason."""


@pytest.mark.parametrize(
    ('async_cls', 'blocking_cls'),
    [
        pytest.param(perennial.AsyncPerennial, perennial.Perennial, id='Perennial'),
        pytest.param(perennial.AsyncNoWaitApp, perennial.NoWaitApp, id='NoWaitApp'),
        pytest.param(perennial.AsyncWorkflowContext, perennial.WorkflowContext, id='WorkflowContext'),
        pytest.param(perennial.AsyncCallerTransaction, perennial.CallerTransaction, id='CallerTransaction'),
        pytest.param(perennial.AsyncCallsNow, perennial.CallsNow, id='CallsNow'),
        pytest.param(perennial.AsyncCallsAfterCommit, perennial.CallsAfterCommit, id='CallsAfterCommit'),
        pytest.param(perennial.AsyncOutboxTransaction, perennial.OutboxTransaction, id='OutboxTransaction'),
        pytest.param(perennial.AsyncOutboxCallsAfterCommit, perennial.OutboxCallsAfterCommit, id='OutboxCallsAfterCommit'),
        pytest.param(perennial.AsyncAttempt, perennial.Attempt, id='Attempt'),
        pytest.param(perennial.AsyncOutputWriter, perennial.OutputWriter, id='OutputWriter'),
        pytest.param(_app.AsyncQueues, _blocking.Queues, id='Queues'),
        pytest.param(_app.AsyncLimits, _blocking.Limits, id='Limits'),
        pytest.param(_app.AsyncSchedules, _blocking.Schedules, id='Schedules'),
        pytest.param(_app.AsyncFeed, _blocking.Feed, id='Feed'),
        pytest.param(_app.AsyncOps, _blocking.Ops, id='Ops'),
    ],
)
def test_async_and_blocking_method_signature_parity(async_cls: type[object], blocking_cls: type[object]) -> None:
    """Every async client/context/sub-surface class matches its blocking twin in public names and parameter kinds, but for the
    members that `_ASYNC_ONLY` names."""
    async_names = {k for k in dir(async_cls) if not k.startswith('_')}
    blocking_names = {k for k in dir(blocking_cls) if not k.startswith('_')}
    async_only = _ASYNC_ONLY.get(async_cls, {}).keys()
    assert async_names - blocking_names == async_only, f'members of the async class only: {async_names - blocking_names}'
    assert blocking_names <= async_names, f'members of the blocking class only: {blocking_names - async_names}'

    for name in sorted(blocking_names):
        # kein-slop: ignore[no-dynamic-getattr] -- `name` iterates `dir()` of the class: the test compares every public member of the two classes
        a_attr = getattr(async_cls, name)
        # kein-slop: ignore[no-dynamic-getattr] -- `name` iterates `dir()` of the class: the test compares every public member of the two classes
        b_attr = getattr(blocking_cls, name)
        if callable(a_attr) and callable(b_attr):
            a_params = [(p.name, p.kind) for p in inspect.signature(a_attr).parameters.values()]
            b_params = [(p.name, p.kind) for p in inspect.signature(b_attr).parameters.values()]
            assert a_params == b_params, f'{async_cls.__name__}.{name} signature mismatch: {a_params} != {b_params}'


@pytest.mark.parametrize(
    ('target', 'kw_only_names'),
    [
        pytest.param(perennial.AsyncPerennial.create, ('database', 'worker', 'scheduler', 'telemetry', 'value_codec', 'refuse_sends_and_starts'), id='AsyncPerennial.create'),
        pytest.param(perennial.Perennial.create, ('database', 'worker', 'scheduler', 'telemetry', 'value_codec', 'refuse_sends_and_starts'), id='Perennial.create'),
        pytest.param(perennial.AsyncPerennial.send, ('delay', 'start_by', 'retention', 'priority'), id='AsyncPerennial.send'),
        pytest.param(perennial.AsyncPerennial.start, ('delay', 'deadline', 'retention', 'priority'), id='AsyncPerennial.start'),
        pytest.param(perennial.AsyncPerennial.wait, ('max_wait',), id='AsyncPerennial.wait'),
        pytest.param(perennial.AsyncPerennial.signal, ('match_key', 'dedup_key'), id='AsyncPerennial.signal'),
        pytest.param(perennial.Perennial.send, ('delay', 'start_by', 'retention', 'priority'), id='Perennial.send'),
        pytest.param(perennial.Perennial.start, ('delay', 'deadline', 'retention', 'priority'), id='Perennial.start'),
        pytest.param(perennial.Perennial.wait, ('max_wait',), id='Perennial.wait'),
        pytest.param(perennial.task, ('execution', 'timeout', 'retry', 'retention'), id='task'),
        pytest.param(perennial.durable_function, ('version', 'execution', 'deadline', 'retention'), id='durable_function'),
        pytest.param(perennial.graph, ('version', 'execution', 'deadline', 'retention', 'check_inputs'), id='graph'),
    ],
)
def test_keyword_only_options_enforced_in_signatures(target: Callable[..., object], kw_only_names: tuple[str, ...]) -> None:
    """Public option parameters are strictly keyword-only at runtime."""
    sig = inspect.signature(target)
    for opt in kw_only_names:
        assert opt in sig.parameters, f'missing parameter {opt!r} on {target!r}'
        assert sig.parameters[opt].kind is inspect.Parameter.KEYWORD_ONLY, (
            f'parameter {opt!r} on {target!r} is {sig.parameters[opt].kind}, expected KEYWORD_ONLY'
        )
