"""A worker whose package and native module come from two builds ends before it takes any work."""

from __future__ import annotations

import asyncio
import pathlib
import shutil

import pytest

import perennial
from perennial._build_text import BUILD_TEXT
from tests.e2e.serve_programs import serve_tasks
from tests.e2e.test_serve_from_user_program_live import program_worker
from tests.e2e.test_six_programs_live_worker import producer, wait_for_live_worker

_SCRIPT = str(pathlib.Path(__file__).resolve().parent / 'serve_programs' / 'serve_async_script.py')
_OTHER_BUILD = '0.9.0 of another source'


def _package_of_another_build(folder: pathlib.Path) -> pathlib.Path:
    """A copy of the installed package, with its native module, whose sources say that they are of another build."""
    package = folder / 'perennial'
    installed = pathlib.Path(perennial.__file__).parent
    # The dev build has its native module beside the sources, as an installed wheel has.
    shutil.copytree(installed, package, ignore=shutil.ignore_patterns('__pycache__'))
    # A musllinux wheel holds libgcc_s in this folder beside the package, and its native module loads it from there.
    libraries = installed.parent / 'perennial_engine.libs'
    if libraries.is_dir():
        shutil.copytree(libraries, folder / libraries.name)
    (package / '_build_text.py').write_text(f'BUILD_TEXT = {_OTHER_BUILD!r}\n', encoding='utf-8')
    return folder


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_with_a_native_module_of_another_build_names_both_builds_and_claims_nothing(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    first_logs, mismatched_logs = tmp_path / 'first', tmp_path / 'mismatched'
    first_logs.mkdir()
    mismatched_logs.mkdir()
    async with producer(serve_tasks.DEFINITIONS, db_url) as app:
        # The first worker installs the schema and opens the id ranges.
        async with program_worker([_SCRIPT], db_url, first_logs):
            await wait_for_live_worker(app, timeout_s=60)
        sent = await app.send(serve_tasks.shared_async_facts, 'waits')
        assert isinstance(sent, perennial.Sent), sent
        package = _package_of_another_build(tmp_path / 'site')
        python_root = pathlib.Path(__file__).resolve().parents[2]
        async with program_worker(
            [_SCRIPT], db_url, mismatched_logs, extra_env={'PYTHONPATH': f'{package}:{python_root}'}
        ) as worker:
            code = await asyncio.to_thread(worker.wait, 60)
        state = await app.state(sent.run)
    stderr = (mismatched_logs / 'err.log').read_text(encoding='utf-8')
    assert code != 0, stderr
    assert 'PerennialDefect' in stderr and repr(BUILD_TEXT) in stderr and repr(_OTHER_BUILD) in stderr, stderr
    assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.TaskRunOpen), state
    assert state.value.state.code is perennial.TaskRunStateCode.WAITING, state
