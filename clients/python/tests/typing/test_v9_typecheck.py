"""Typing tests: strict pyright on `horsies/` and all v9 test/program files (52 NEG cases), plus async/blocking signature parity."""

from __future__ import annotations

import inspect
import json
import pathlib
import subprocess
import sys

import pytest

import horsies
import horsies._app as _app
import horsies._blocking as _blocking

_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]
_V9_ROOT = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v9'
)


@pytest.mark.skip(reason='the v10 surface tests of the client lanes replace the frozen v9 stub comparison')
def test_v9_strict_pyright_and_negative_cases(tmp_path: pathlib.Path) -> None:
    """Strict pyright passes with 0 errors on `horsies` and all 55 v9 test/program files (52 NEG lines)."""
    pyright_bin = pathlib.Path(sys.executable).parent / 'pyright'
    assert pyright_bin.exists(), f'pyright not found at {pyright_bin}'

    pkg_res = subprocess.run(
        [str(pyright_bin), '-p', 'pyproject.toml', 'horsies'],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert pkg_res.returncode == 0, f'package pyright failed:\n{pkg_res.stdout}\n{pkg_res.stderr}'

    neg_file = _V9_ROOT / 'tests' / 'python' / 'negative_cases.py'
    neg_count = sum(1 for line in neg_file.read_text(encoding='utf-8').splitlines() if '# NEG:' in line)
    assert neg_count >= 52, f'expected at least 52 NEG lines, found {neg_count}'

    cfg_path = tmp_path / 'v9-pyright.json'
    rel = lambda target: str(pathlib.Path(target).relative_to(tmp_path, walk_up=True))
    cfg_path.write_text(
        json.dumps(
            {
                'include': [
                    rel(_V9_ROOT / 'tests' / 'python'),
                    rel(_V9_ROOT / 'programs' / 'python'),
                    rel(_V9_ROOT / 'programs' / 'acme-billing' / 'python'),
                ],
                'extraPaths': [
                    rel(_PY_CLIENT_DIR),
                    rel(_V9_ROOT / 'tests' / 'python'),
                    rel(_V9_ROOT / 'programs' / 'acme-billing' / 'python' / 'src'),
                ],
                'pythonVersion': '3.13',
                'typeCheckingMode': 'strict',
                'reportMissingModuleSource': False,
            }
        ),
        encoding='utf-8',
    )
    v9_res = subprocess.run(
        [str(pyright_bin), '-p', str(cfg_path)],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert v9_res.returncode == 0, f'v9 pyright failed:\n{v9_res.stdout}\n{v9_res.stderr}'


@pytest.mark.parametrize(
    ('async_cls', 'blocking_cls'),
    [
        pytest.param(horsies.AsyncHorsies, horsies.Horsies, id='Horsies'),
        pytest.param(horsies.AsyncNoWaitApp, horsies.NoWaitApp, id='NoWaitApp'),
        pytest.param(horsies.AsyncWorkflowContext, horsies.WorkflowContext, id='WorkflowContext'),
        pytest.param(horsies.AsyncCallerTransaction, horsies.CallerTransaction, id='CallerTransaction'),
        pytest.param(horsies.AsyncAttempt, horsies.Attempt, id='Attempt'),
        pytest.param(horsies.AsyncOutputWriter, horsies.OutputWriter, id='OutputWriter'),
        pytest.param(_app.AsyncQueues, _blocking.Queues, id='Queues'),
        pytest.param(_app.AsyncLimits, _blocking.Limits, id='Limits'),
        pytest.param(_app.AsyncSchedules, _blocking.Schedules, id='Schedules'),
        pytest.param(_app.AsyncFeed, _blocking.Feed, id='Feed'),
        pytest.param(_app.AsyncOps, _blocking.Ops, id='Ops'),
    ],
)
def test_async_and_blocking_method_signature_parity(async_cls: type[object], blocking_cls: type[object]) -> None:
    """Every async client/context/sub-surface class matches its blocking twin in public names and parameter kinds."""
    async_names = {k for k in dir(async_cls) if not k.startswith('_')}
    blocking_names = {k for k in dir(blocking_cls) if not k.startswith('_')}
    assert async_names == blocking_names, f'member mismatch: {async_names ^ blocking_names}'

    for name in sorted(async_names):
        a_attr = getattr(async_cls, name)
        b_attr = getattr(blocking_cls, name)
        if callable(a_attr) and callable(b_attr):
            a_params = [(p.name, p.kind) for p in inspect.signature(a_attr).parameters.values()]
            b_params = [(p.name, p.kind) for p in inspect.signature(b_attr).parameters.values()]
            assert a_params == b_params, f'{async_cls.__name__}.{name} signature mismatch: {a_params} != {b_params}'


@pytest.mark.parametrize(
    ('target', 'kw_only_names'),
    [
        pytest.param(horsies.AsyncHorsies.create, ('database', 'worker', 'scheduler', 'telemetry', 'value_codec', 'refuse_sends_and_starts'), id='AsyncHorsies.create'),
        pytest.param(horsies.Horsies.create, ('database', 'worker', 'scheduler', 'telemetry', 'value_codec', 'refuse_sends_and_starts'), id='Horsies.create'),
        pytest.param(horsies.AsyncHorsies.send, ('key', 'delay', 'deadline', 'retention'), id='AsyncHorsies.send'),
        pytest.param(horsies.AsyncHorsies.start, ('key', 'delay', 'deadline', 'retention'), id='AsyncHorsies.start'),
        pytest.param(horsies.AsyncHorsies.wait, ('max_wait',), id='AsyncHorsies.wait'),
        pytest.param(horsies.AsyncHorsies.signal, ('match_key', 'dedup_key'), id='AsyncHorsies.signal'),
        pytest.param(horsies.Horsies.send, ('key', 'delay', 'deadline', 'retention'), id='Horsies.send'),
        pytest.param(horsies.Horsies.start, ('key', 'delay', 'deadline', 'retention'), id='Horsies.start'),
        pytest.param(horsies.Horsies.wait, ('max_wait',), id='Horsies.wait'),
        pytest.param(horsies.task, ('execution', 'timeout', 'retry', 'retention'), id='task'),
        pytest.param(horsies.durable_function, ('version', 'execution', 'deadline', 'retention'), id='durable_function'),
        pytest.param(horsies.graph, ('version', 'execution', 'deadline', 'retention', 'check_inputs'), id='graph'),
    ],
)
def test_keyword_only_options_enforced_in_signatures(target: object, kw_only_names: tuple[str, ...]) -> None:
    """Public option parameters are strictly keyword-only at runtime."""
    sig = inspect.signature(target)  # type: ignore[arg-type]
    for opt in kw_only_names:
        assert opt in sig.parameters, f'missing parameter {opt!r} on {target!r}'
        assert sig.parameters[opt].kind is inspect.Parameter.KEYWORD_ONLY, (
            f'parameter {opt!r} on {target!r} is {sig.parameters[opt].kind}, expected KEYWORD_ONLY'
        )
