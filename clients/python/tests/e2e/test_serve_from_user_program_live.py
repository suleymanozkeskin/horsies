# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live workers started by the user's own program (`app.serve()`, no `perennial worker`): every kind of seat boots a child
that runs the program again with the interpreter options and the arguments of the worker."""

from __future__ import annotations

import asyncio
import contextlib
import os
import pathlib
import signal
import site
import subprocess
import sys
from collections.abc import AsyncGenerator, Sequence

import psutil
import psycopg
import pytest
from psycopg import sql

import perennial
import perennial._core as _core
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e import test_task_processes_live as helpers
from tests.e2e.serve_programs import serve_tasks, starts_a_program_app
from tests.e2e.test_six_programs_live_worker import _producer, _wait_for_live_worker

_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
_PROGRAMS = pathlib.Path(__file__).resolve().parent / 'serve_programs'
_STOP_SECONDS = 20
_BOOT_REFUSAL_SECONDS = 90


def _worker_environment(db_url: str, extra: dict[str, str] | None) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if key != 'PERENNIAL_APP_LOCATOR'}
    env['DATABASE_URL'] = db_url
    env['PYTHONPATH'] = str(_PY_ROOT)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    env.update(extra or {})
    return env


@contextlib.asynccontextmanager
async def _program_worker(
    command: Sequence[str], db_url: str, log_dir: pathlib.Path, *, extra_env: dict[str, str] | None = None
) -> AsyncGenerator[subprocess.Popen[str]]:
    """Starts the user's program (`python <command>`) as the worker, with no locator in its environment."""
    with (log_dir / 'out.log').open('w') as out, (log_dir / 'err.log').open('w') as err:
        proc = subprocess.Popen(  # noqa: ASYNC220 -- the start of the program under test does not wait; the stop below is bounded
            [sys.executable, *command],
            cwd=str(_PY_ROOT),
            env=_worker_environment(db_url, extra_env),
            stdout=out,
            stderr=err,
            text=True,
        )
        try:
            yield proc
        finally:
            children = psutil.Process(proc.pid).children(recursive=True) if proc.poll() is None else []
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=_STOP_SECONDS)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            for child in children:
                with contextlib.suppress(psutil.NoSuchProcess):
                    child.kill()


async def _facts_of_each_seat(app: perennial.AsyncPerennial) -> dict[str, serve_tasks.ChildFacts]:
    found: dict[str, serve_tasks.ChildFacts] = {}
    for kind, task in (
        ('isolated', serve_tasks.isolated_facts),
        ('shared_async', serve_tasks.shared_async_facts),
        ('shared_thread', serve_tasks.shared_thread_facts),
    ):
        out = await helpers._end(app, await helpers._sent(app, task, kind), seconds=60)
        assert isinstance(out, perennial.Completed), (kind, out)
        found[kind] = out.value
    return found


def _assert_each_seat_ran_in_its_own_child(
    found: dict[str, serve_tasks.ChildFacts], worker_pid: int, *, optimize: int, dev_mode: bool
) -> None:
    pids = {facts.pid for facts in found.values()}
    assert len(pids) == 3 and worker_pid not in pids, (found, worker_pid)
    for kind, facts in found.items():
        assert facts.optimize == optimize, (kind, facts)
        assert facts.dev_mode is dev_mode, (kind, facts)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_script_serving_the_async_app_runs_tasks_on_every_kind_of_seat(db_url: str, tmp_path: pathlib.Path) -> None:
    script = str(_PROGRAMS / 'serve_async_script.py')
    async with _program_worker([script, '--label', 'one two'], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            found = await _facts_of_each_seat(app)
    _assert_each_seat_ran_in_its_own_child(found, worker.pid, optimize=0, dev_mode=False)
    for facts in found.values():
        assert facts.argv == [script, '--label', 'one two'], facts
        assert facts.main_file == script and facts.main_module == ''


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_script_serving_the_blocking_app_runs_tasks_on_every_kind_of_seat(db_url: str, tmp_path: pathlib.Path) -> None:
    script = str(_PROGRAMS / 'serve_blocking_script.py')
    async with _program_worker([script], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            found = await _facts_of_each_seat(app)
    _assert_each_seat_ran_in_its_own_child(found, worker.pid, optimize=0, dev_mode=False)
    assert {facts.argv[0] for facts in found.values()} == {script}


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_program_started_with_dash_m_runs_again_as_a_module_in_each_child(db_url: str, tmp_path: pathlib.Path) -> None:
    module = 'tests.e2e.serve_programs.serve_module'
    async with _program_worker(['-m', module, 'first', '--flag'], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            found = await _facts_of_each_seat(app)
    _assert_each_seat_ran_in_its_own_child(found, worker.pid, optimize=0, dev_mode=False)
    for facts in found.values():
        assert facts.main_module == module, facts
        assert facts.argv[1:] == ['first', '--flag'], facts


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_stop_handler_of_the_program_runs_during_serve_and_after_it(db_url: str, tmp_path: pathlib.Path) -> None:
    async with _program_worker([str(_PROGRAMS / 'serve_beside_a_host_handler.py')], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
        worker.send_signal(signal.SIGTERM)
        ended = await asyncio.to_thread(worker.wait, _STOP_SECONDS)
    said = (tmp_path / 'out.log').read_text()
    assert ended == 0, (said, (tmp_path / 'err.log').read_text()[-3000:])
    assert 'served: True, stops of the host during: 1, after: 1' in said, said


_OWN_PROGRAM = 'from tests.e2e.serve_programs.serve_blocking_script import main\nraise SystemExit(main())\n'
_WORKER_COMMAND = (
    'from perennial.core.cli import main\n'
    "raise SystemExit(main(['worker', 'tests.e2e.serve_programs.vendored_app:app']))\n"
)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('program', [_OWN_PROGRAM, _WORKER_COMMAND], ids=['its-own-serve', 'the-worker-command'])
async def test_a_program_that_finds_perennial_in_a_vendor_folder_starts_its_children(
    db_url: str, tmp_path: pathlib.Path, program: str
) -> None:
    """The interpreter of the worker finds no `perennial`: `-S` leaves out the site-packages and `-E` the `PYTHONPATH`. The
    program adds the folders itself, and only its children get them from the worker."""
    vendor = tmp_path / 'vendor'
    vendor.mkdir()
    (vendor / 'perennial').symlink_to(pathlib.Path(perennial.__file__).parent, target_is_directory=True)
    folders = [str(vendor), str(_PY_ROOT), *site.getsitepackages()]
    script = tmp_path / 'vendored_worker.py'
    body = program.replace('\n', '\n    ')
    script.write_text(f"import sys\nsys.path[1:1] = {folders!r}\nif __name__ == '__main__':\n    {body}", encoding='utf-8')
    # `-c` finds the modules of the current folder, so the control runs in a folder that has none.
    without = subprocess.run(  # noqa: ASYNC221 -- a short interpreter run
        [sys.executable, '-E', '-S', '-c', 'import perennial'], cwd=tmp_path, capture_output=True, text=True, check=False
    )
    assert 'No module named' in without.stderr, without
    async with _program_worker(['-E', '-S', str(script)], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            found = await _facts_of_each_seat(app)
    _assert_each_seat_ran_in_its_own_child(found, worker.pid, optimize=0, dev_mode=False)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('options', 'optimize', 'dev_mode'),
    [(['-O'], 1, False), (['-X', 'dev'], 0, True), (['-OO', '-Xdev'], 2, True)],
    ids=['optimize', 'dev-mode', 'optimize-twice-and-dev-mode-joined'],
)
async def test_each_child_sees_the_interpreter_options_of_the_worker(
    db_url: str, tmp_path: pathlib.Path, options: list[str], optimize: int, dev_mode: bool
) -> None:
    script = str(_PROGRAMS / 'serve_blocking_script.py')
    async with _program_worker([*options, script], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            found = await _facts_of_each_seat(app)
    _assert_each_seat_ran_in_its_own_child(found, worker.pid, optimize=optimize, dev_mode=dev_mode)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_program_that_skips_serve_in_the_child_ends_the_serve_with_a_refusal_not_a_hang(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    script = str(_PROGRAMS / 'serve_skipped_in_child.py')
    marker = str(tmp_path / 'first-run')
    async with _program_worker([script], db_url, tmp_path, extra_env={'SERVE_PROGRAM_FIRST_RUN_MARKER': marker}) as worker:
        code = await helpers_wait_for_exit(worker)
    out = (tmp_path / 'out.log').read_text(encoding='utf-8')
    assert code == 1, (code, out)
    assert 'CHILD_BOOT_ATTEMPTS_EXHAUSTED' in out, out
    boot_failed = _core.protocol_numbers().boot_failed_exit_code
    assert f'exit code {boot_failed}' in (tmp_path / 'err.log').read_text(encoding='utf-8')
    assert 'the program ended before app.serve()' in (tmp_path / 'err.log').read_text(encoding='utf-8')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_program_whose_worker_name_and_settings_hold_the_process_id_boots_and_serves(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _program_worker([str(_PROGRAMS / 'serve_named_by_process_script.py')], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            found = await _facts_of_each_seat(app)
    _assert_each_seat_ran_in_its_own_child(found, worker.pid, optimize=0, dev_mode=False)
    assert 'another app' not in (tmp_path / 'err.log').read_text(encoding='utf-8')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_program_that_serves_a_second_app_is_refused_and_no_child_runs_the_code_of_the_first_one(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _program_worker([str(_PROGRAMS / 'serve_two_apps_script.py')], db_url, tmp_path) as worker:
        code = await helpers_wait_for_exit(worker)
    out = (tmp_path / 'out.log').read_text(encoding='utf-8')
    assert code == 1, (code, out)
    assert 'CHILD_BOOT_ATTEMPTS_EXHAUSTED' in out, out
    assert 'the program of the child serves another app than the worker' in out, out
    assert 'the task "sp_second_app_only" is not in the child' in out, out


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_started_with_dash_c_is_refused_when_serve_starts(db_url: str, tmp_path: pathlib.Path) -> None:
    program = (
        'import asyncio, perennial\n'
        'from tests.e2e.serve_programs import serve_tasks\n'
        'async def main():\n'
        '    created = perennial.AsyncPerennial.create(serve_tasks.DEFINITIONS, database=serve_tasks.database(), '
        'worker=serve_tasks.build_worker())\n'
        '    async with created.value as app:\n'
        '        return await app.serve()\n'
        'result = asyncio.run(main())\n'
        'print(repr(result))\n'
        'print("field=" + (result.error.field if isinstance(result, perennial.Err) else ""))\n'
        'raise SystemExit(0 if isinstance(result, perennial.Ok) else 1)\n'
    )
    async with _program_worker(['-c', program], db_url, tmp_path) as worker:
        code = await helpers_wait_for_exit(worker)
    out = (tmp_path / 'out.log').read_text(encoding='utf-8')
    assert code == 1, (code, out)
    assert 'WORKER_ENTRY_NOT_RERUNNABLE' in out and 'field=sys.orig_argv' in out and 'COMMAND_TEXT' in out, out


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_second_serve_at_the_same_time_is_a_defect_and_the_first_worker_runs_its_tasks_and_stops(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _program_worker([str(_PROGRAMS / 'serve_twice_at_once_script.py')], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            found = await _facts_of_each_seat(app)
        worker.send_signal(signal.SIGTERM)
        code = await helpers_wait_for_exit(worker)
    out = (tmp_path / 'out.log').read_text(encoding='utf-8')
    assert code == 0, (code, out)
    _assert_each_seat_ran_in_its_own_child(found, worker.pid, optimize=0, dev_mode=False)
    assert 'a worker of this program runs already: serve one app for each process' in out, out


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_program_that_a_task_of_perennial_worker_starts_serves_its_own_app_in_its_children(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    script = str(_PROGRAMS / 'serve_async_script.py')
    command = ['-m', 'perennial.core.cli', 'worker', 'tests.e2e.serve_programs.starts_a_program_app:app']
    admin_url, name, program_url = create_temp_database()
    program = starts_a_program_app.ProgramToRun(
        script=script,
        database_url=program_url,
        output_file=str(tmp_path / 'program.log'),
        stop_file=str(tmp_path / 'stop'),
    )
    try:
        async with _program_worker(command, db_url, tmp_path):
            async with (
                _producer(starts_a_program_app.DEFINITIONS, db_url) as outer,
                _producer(serve_tasks.DEFINITIONS, program_url) as inner,
            ):
                await _wait_for_live_worker(outer, timeout_s=60)
                run = await helpers._sent(outer, starts_a_program_app.run_program, program)
                await _wait_for_live_worker(inner, timeout_s=60)
                found = await _facts_of_each_seat(inner)
                (tmp_path / 'stop').write_text('stop', encoding='utf-8')
                ended = await helpers._end(outer, run, seconds=60)
    finally:
        drop_temp_database(admin_url, name)
    assert {facts.main_file for facts in found.values()} == {script}, found
    assert isinstance(ended, perennial.Completed) and ended.value == 0, (ended, pathlib.Path(program.output_file).read_text())


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_drained_worker_ends_its_serve_with_the_drain_as_the_cause(db_url: str, tmp_path: pathlib.Path) -> None:
    async with _program_worker([str(_PROGRAMS / 'serve_async_script.py')], db_url, tmp_path) as worker:
        async with _producer(serve_tasks.DEFINITIONS, db_url) as app:
            await _wait_for_live_worker(app, timeout_s=60)
            health = await app.ops.health()
            assert isinstance(health, perennial.Found) and len(health.value.workers) == 1, health
            drained = await app.ops.drain_worker(health.value.workers[0].id, reason='the test drains the worker')
            assert isinstance(drained, perennial.Applied), drained
        code = await helpers_wait_for_exit(worker)
    out = (tmp_path / 'out.log').read_text(encoding='utf-8')
    assert code == 0, (code, out)
    assert 'serve ended: Ok(WorkerStopped(cause=<WorkerStopCause.DRAIN_REQUEST:' in out, out


def _rename_database(admin_url: str, name: str, new_name: str) -> None:
    with psycopg.connect(admin_url, autocommit=True) as connection:
        connection.execute(
            sql.SQL('ALTER DATABASE {} RENAME TO {}').format(sql.Identifier(name), sql.Identifier(new_name))
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_program_that_serves_again_after_a_refusal_still_delivers_notices_to_its_handler(
    tmp_path: pathlib.Path,
) -> None:
    admin_url, name, url = create_temp_database()
    away = f'{name}_away'
    notices = tmp_path / 'notices.log'
    program = [str(_PROGRAMS / 'serve_again_script.py')]
    extra_env = {'PERENNIAL_NOTICE_MARKER_FILE': str(notices)}

    def was_refused() -> bool:
        return 'refused: DATABASE_DROPPED' in (tmp_path / 'out.log').read_text(encoding='utf-8')

    def has_notice() -> bool:
        return notices.exists() and notices.read_text(encoding='utf-8') != ''

    _rename_database(admin_url, name, away)
    try:
        async with _program_worker(program, url, tmp_path, extra_env=extra_env):
            await helpers.until(was_refused, seconds=_BOOT_REFUSAL_SECONDS, what='the first serve was refused')
            _rename_database(admin_url, away, name)
            async with _producer(serve_tasks.DEFINITIONS, url) as app:
                await _wait_for_live_worker(app, timeout_s=60)
                await _facts_of_each_seat(app)
                await helpers.until(has_notice, seconds=30, what='the handler of the program got a notice')
    finally:
        drop_temp_database(admin_url, name)
        drop_temp_database(admin_url, away)


async def helpers_wait_for_exit(proc: subprocess.Popen[str]) -> int:
    """Waits for the program to end by itself within `_BOOT_REFUSAL_SECONDS`."""
    await helpers._until(lambda: proc.poll() is not None, seconds=_BOOT_REFUSAL_SECONDS, what='the program ended')
    assert proc.returncode is not None
    return proc.returncode


# Public names of the shared live-worker helpers: other test modules import these.
facts_of_each_seat = _facts_of_each_seat
program_worker = _program_worker
