"""Live tests of the cross-language boundary: a reader of one client family against a database
installed and filled by a writer of another family.

Each writer language gets one template database: a live worker (with the scheduler) of that
language installs the schema, registers ``xlang_task``, ``xlang_workflow`` and ``xlang_schedule``,
then stops. Every test clones the writer's template, writes the work with the writer client when
the path needs it, runs the reader client, and checks the named refusal
``DATABASE_OF_OTHER_CLIENT_FAMILY`` and that the work stayed as it was.

Programs:
- Python: ``crossclient.cross_language.py_app`` in this client's interpreter.
- TypeScript: ``crossclient.cross_language/ts_app.ts`` with Bun and the dev addon named by
  ``PERENNIAL_NATIVE_ADDON_PATH`` (default: the built ``clients/typescript/bridge`` addon).
- Rust: the binary ``PERENNIAL_XLANG_RUST_BIN`` (default ``<repo>/target/debug/perennial-xlang``)
  built from ``crossclient/cross_language/rust/Cargo.toml``.

Run from the repository root:
``pytest -c clients/python/pyproject.toml --rootdir . crossclient/cross_language -q``
with ``PERENNIAL_TEST_DATABASE_URL`` and ``PERENNIAL_TEST_DATABASE_PREFIX=perennial_xlang_``.
"""

from __future__ import annotations

import os
import re
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import psutil
import psycopg
import pytest
from psycopg import sql

from tests.environment import database_prefix, database_url_or_none

REPO_ROOT: Final = Path(__file__).resolve().parents[2]
NATIVE_ADDON_ENV: Final = 'PERENNIAL_NATIVE_ADDON_PATH'
RUST_BIN_ENV: Final = 'PERENNIAL_XLANG_RUST_BIN'
OTHER_FAMILY_CODE: Final = 'DATABASE_OF_OTHER_CLIENT_FAMILY'
FAMILY_OF: Final = {'python': 'PYTHON', 'rust': 'RUST', 'typescript': 'TYPESCRIPT'}
LANGUAGES: Final = ('python', 'rust', 'typescript')
READER_AND_WRITER_LANGUAGES: Final = tuple(
    (writer, reader)
    for writer in LANGUAGES
    for reader in LANGUAGES
    if writer != reader
)
PATHS: Final = (
    'worker_claim_task',
    'worker_wake_workflow',
    'app_read_run',
    'schedule_fire',
    'install_or_deploy',
)
WAIT_READY_SECONDS: Final = 60.0
WORKER_STOP_SECONDS: Final = 30.0
REFUSAL_SECONDS: Final = 20.0
POLL_SECONDS: Final = 0.1


@dataclass(frozen=True)
class ProcessResult:
    exit_code: int | None
    timed_out: bool
    output: str


@dataclass(frozen=True)
class Template:
    name: str
    url: str
    family: str


def _admin_url() -> str:
    value = database_url_or_none()
    if not value:
        pytest.fail('PERENNIAL_TEST_DATABASE_URL is not set')
    return value


def _new_database_name(label: str) -> str:
    prefix = database_prefix()
    if not prefix.startswith('perennial_xlang_'):
        pytest.fail(
            f'PERENNIAL_TEST_DATABASE_PREFIX must start with perennial_xlang_, got {prefix!r}'
        )
    return f'{prefix}{label}_{uuid.uuid4().hex[:12]}'


def _admin_execute(statement: str | sql.Composed, params: tuple[Any, ...] = ()) -> None:
    with psycopg.connect(_admin_url(), autocommit=True) as connection:
        connection.execute(statement, params)


def _create_database(name: str, template: str | None = None) -> str:
    if template is None:
        _admin_execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
    else:
        _admin_execute(
            sql.SQL('DROP DATABASE IF EXISTS {} WITH (FORCE)').format(sql.Identifier(name))
        )
        _admin_execute(
            sql.SQL('CREATE DATABASE {} TEMPLATE {}').format(
                sql.Identifier(name), sql.Identifier(template)
            )
        )
    parsed = _admin_url().rsplit('/', 1)[0]
    return f'{parsed}/{name}'


def _drop_database(name: str) -> None:
    _admin_execute(
        'SELECT pg_terminate_backend(pid) FROM pg_stat_activity '
        'WHERE datname = %s AND pid <> pg_backend_pid()',
        (name,),
    )
    _admin_execute(sql.SQL('DROP DATABASE IF EXISTS {} WITH (FORCE)').format(sql.Identifier(name)))


def _addon_path() -> str:
    named = os.environ.get(NATIVE_ADDON_ENV, '')
    if named:
        path = Path(named)
        if not path.is_absolute():
            pytest.fail(f'{NATIVE_ADDON_ENV} must be an absolute path, got {named!r}')
        if not path.is_file():
            pytest.fail(f'{NATIVE_ADDON_ENV} names no addon file: {named}')
        return str(path)
    candidate = REPO_ROOT / 'clients/typescript/bridge/perennial.linux-x64-gnu.node'
    if not candidate.is_file():
        pytest.fail(f'the TypeScript addon does not exist: {candidate}')
    return str(candidate)


def _rust_binary() -> str:
    named = os.environ.get(RUST_BIN_ENV, '')
    candidate = Path(named) if named else REPO_ROOT / 'target/debug/perennial-xlang'
    if not candidate.is_file():
        pytest.fail(
            f'the Rust cross-language helper does not exist: {candidate}; build it with '
            'cargo build --manifest-path crossclient/cross_language/rust/Cargo.toml --offline'
        )
    return str(candidate)


def _command_of(language: str) -> list[str]:
    match language:
        case 'python':
            return [sys.executable, '-m', 'crossclient.cross_language.py_app']
        case 'typescript':
            return ['bun', str(REPO_ROOT / 'crossclient/cross_language/ts_app.ts')]
        case 'rust':
            return [_rust_binary()]
        case other:
            raise AssertionError(f'unknown language {other}')


def _environment_of(language: str, database_url: str) -> dict[str, str]:
    environment = dict(os.environ)
    environment['PERENNIAL_XLANG_DATABASE_URL'] = database_url
    match language:
        case 'python':
            environment['PYTHONPATH'] = f'{REPO_ROOT}:{REPO_ROOT / "clients/python"}'
        case 'typescript':
            addon = _addon_path()
            environment[NATIVE_ADDON_ENV] = addon
            preload = REPO_ROOT / 'clients/typescript/tests/support/dev_addon_preload.ts'
            option = f'--preload={preload}'
            current = environment.get('BUN_OPTIONS', '')
            if option not in current:
                environment['BUN_OPTIONS'] = option if not current else f'{current} {option}'
        case 'rust':
            pass
        case other:
            raise AssertionError(f'unknown language {other}')
    return environment


def _spawn(
    language: str, database_url: str, arguments: list[str]
) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [*_command_of(language), *arguments],
        cwd=str(REPO_ROOT),
        env=_environment_of(language, database_url),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )


def _stop_process_tree(process: subprocess.Popen[str]) -> None:
    try:
        children = psutil.Process(process.pid).children(recursive=True)
    except psutil.NoSuchProcess:
        children = []
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    for child in children:
        if child.is_running():
            try:
                child.kill()
            except psutil.NoSuchProcess:
                pass


def _run(
    language: str,
    database_url: str,
    arguments: list[str],
    timeout: float,
) -> ProcessResult:
    process = _spawn(language, database_url, arguments)
    try:
        stdout, stderr = process.communicate(timeout=timeout)
        return ProcessResult(process.returncode, False, stdout + stderr)
    except subprocess.TimeoutExpired:
        _stop_process_tree(process)
        stdout, stderr = process.communicate(timeout=5)
        return ProcessResult(process.returncode, True, stdout + stderr)


def _send(language: str, database_url: str, command: str) -> str:
    result = _run(language, database_url, [command], timeout=REFUSAL_SECONDS)
    if result.timed_out or result.exit_code != 0:
        pytest.fail(
            f'{language} {command} did not succeed (exit={result.exit_code}, '
            f'timed_out={result.timed_out}):\n{result.output}'
        )
    match = re.search(r'^RUN_ID (.+)$', result.output, re.MULTILINE)
    if match is None:
        pytest.fail(f'{language} {command} printed no RUN_ID:\n{result.output}')
    return match.group(1).strip()


def _refusal_code(output: str) -> str | None:
    match = re.search(r'^REFUSAL (\S+)', output, re.MULTILINE)
    return None if match is None else match.group(1)


def _family_detail_matches(detail: str, writer: str, reader: str) -> bool:
    return FAMILY_OF[writer] in detail and FAMILY_OF[reader] in detail


def _assert_named_refusal(
    result: ProcessResult,
    *,
    writer: str,
    reader: str,
    what: str,
) -> None:
    if result.timed_out:
        pytest.fail(
            f'{what}: the {reader} process stayed alive against the {writer} database '
            f'(wrong success or hang):\n{result.output}'
        )
    code = _refusal_code(result.output)
    if code != OTHER_FAMILY_CODE:
        pytest.fail(
            f'{what}: expected refusal {OTHER_FAMILY_CODE}, got exit={result.exit_code} '
            f'code={code!r}:\n{result.output}'
        )
    detail_line = next(
        (line for line in result.output.splitlines() if line.startswith(f'REFUSAL {OTHER_FAMILY_CODE}')),
        '',
    )
    if not _family_detail_matches(detail_line, writer, reader):
        pytest.fail(
            f'{what}: the refusal detail does not name {FAMILY_OF[writer]} and '
            f'{FAMILY_OF[reader]}:\n{result.output}'
        )


def _run_uuid(run_text: str) -> Any:
    import perennial

    parsed = perennial.TaskRunId.parse(run_text)
    if not isinstance(parsed, perennial.Ok):
        raise AssertionError(f'a task run id did not parse: {parsed!r}')
    # SAFETY: test helper reads the client's id object; the database column is uuid.
    return parsed.value._uuid  # pyright: ignore[reportPrivateUsage]


def _workflow_uuid(run_text: str) -> Any:
    import perennial

    parsed = perennial.WorkflowRunId.parse(run_text)
    if not isinstance(parsed, perennial.Ok):
        raise AssertionError(f'a workflow run id did not parse: {parsed!r}')
    # SAFETY: test helper reads the client's id object; the database column is uuid.
    return parsed.value._uuid  # pyright: ignore[reportPrivateUsage]


def _query(database_url: str, statement: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    with psycopg.connect(database_url) as connection:
        return connection.execute(statement, params).fetchall()


def _execute(database_url: str, statement: str, params: tuple[Any, ...] = ()) -> None:
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(statement, params)


def _wait_until(check: Any, what: str, process: subprocess.Popen[str] | None = None) -> None:
    deadline = time.monotonic() + WAIT_READY_SECONDS
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            stdout, stderr = process.communicate(timeout=5)
            pytest.fail(
                f'{what}: the writer worker exited early with code {process.returncode}:\n'
                f'{stdout}{stderr}'
            )
        try:
            if check():
                return
        except psycopg.Error:
            pass
        time.sleep(POLL_SECONDS)
    pytest.fail(f'{what}: timed out after {WAIT_READY_SECONDS} s')


def _create_template(writer: str) -> Template:
    name = _new_database_name(f'tpl_{writer}')
    url = _create_database(name)
    process = _spawn(writer, url, ['worker'])
    try:
        return _fill_template(writer, name, url, process)
    except BaseException:
        if process.poll() is None:
            _stop_process_tree(process)
        _drop_database(name)
        raise


def _fill_template(
    writer: str, name: str, url: str, process: subprocess.Popen[str]
) -> Template:
    def ready() -> bool:
        family = _query(url, 'SELECT family FROM perennial.perennial_client_family')
        if family != [(FAMILY_OF[writer],)]:
            return False
        schedules = _query(
            url,
            'SELECT s.fire_count FROM perennial.perennial_schedule_state s '
            'JOIN perennial.perennial_schedule_names n '
            'ON n.schedule_name_id = s.schedule_name_id WHERE n.name = %s',
            ('xlang_schedule',),
        )
        if schedules != [(0,)]:
            return False
        workers = _query(url, 'SELECT count(*) FROM perennial.perennial_workers')
        return workers == [(1,)]

    _wait_until(ready, f'{writer} writer template is registered', process)
    # Wait until the worker has written a snapshot, so the stop is a clean drain. The end of the boot writes one, and the
    # snapshot loop writes the next at its start.
    _wait_until(
        lambda: _query(url, 'SELECT EXISTS (SELECT FROM perennial.perennial_worker_states)') == [(True,)],
        f'{writer} writer worker is serving',
        process,
    )
    process.send_signal(signal.SIGTERM)
    try:
        stdout, stderr = process.communicate(timeout=WORKER_STOP_SECONDS)
    except subprocess.TimeoutExpired:
        _stop_process_tree(process)
        stdout, stderr = process.communicate(timeout=5)
        pytest.fail(
            f'the {writer} writer worker did not stop cleanly:\n{stdout}{stderr}'
        )
    if process.returncode != 0:
        pytest.fail(
            f'the {writer} writer worker stopped with code {process.returncode}:\n'
            f'{stdout}{stderr}'
        )
    _admin_execute(
        'SELECT pg_terminate_backend(pid) FROM pg_stat_activity '
        'WHERE datname = %s AND pid <> pg_backend_pid()',
        (name,),
    )
    return Template(name=name, url=url, family=FAMILY_OF[writer])


@pytest.fixture(scope='session')
def templates() -> Iterator[dict[str, Template]]:
    created: dict[str, Template] = {}
    try:
        for writer in LANGUAGES:
            created[writer] = _create_template(writer)
        yield created
    finally:
        for template in created.values():
            _drop_database(template.name)


def _clone(template: Template) -> tuple[str, str]:
    name = _new_database_name(f'run_{uuid.uuid4().hex[:8]}')
    url = _create_database(name, template=template.name)
    return name, url


def _run_path(writer: str, reader: str, path: str, url: str) -> None:
    match path:
        case 'worker_claim_task':
            run_id = _send(writer, url, 'send')
            before = _query(
                url,
                'SELECT state, claimed_at FROM perennial.perennial_attempt_queue '
                'WHERE task_run_id = %s',
                (_run_uuid(run_id),),
            )
            assert before == [(1, None)], before
            result = _run(reader, url, ['worker'], timeout=REFUSAL_SECONDS)
            _assert_named_refusal(
                result,
                writer=writer,
                reader=reader,
                what='worker claiming a task run',
            )
            after = _query(
                url,
                'SELECT state, claimed_at FROM perennial.perennial_attempt_queue '
                'WHERE task_run_id = %s',
                (_run_uuid(run_id),),
            )
            workers = _query(url, 'SELECT count(*) FROM perennial.perennial_workers')
            assert after == [(1, None)], 'the reader worker changed the claimed task run'
            assert workers == [(1,)], 'the refused worker registered a worker row'
        case 'worker_wake_workflow':
            run_id = _send(writer, url, 'start')
            before = _query(
                url,
                'SELECT state, claimed_at FROM perennial.perennial_wake_up_queue '
                'WHERE workflow_run_id = %s',
                (_workflow_uuid(run_id),),
            )
            assert before == [(1, None)], before
            result = _run(reader, url, ['worker'], timeout=REFUSAL_SECONDS)
            _assert_named_refusal(
                result,
                writer=writer,
                reader=reader,
                what='worker waking a workflow run',
            )
            after = _query(
                url,
                'SELECT state, claimed_at FROM perennial.perennial_wake_up_queue '
                'WHERE workflow_run_id = %s',
                (_workflow_uuid(run_id),),
            )
            ended = _query(
                url,
                'SELECT ended_at FROM perennial.perennial_workflow_runs WHERE id = %s',
                (_workflow_uuid(run_id),),
            )
            assert after == [(1, None)], 'the reader worker claimed the workflow wake-up'
            assert ended == [(None,)], 'the reader worker changed the workflow run'
        case 'app_read_run':
            run_id = _send(writer, url, 'send')
            result = _run(reader, url, ['read', run_id], timeout=REFUSAL_SECONDS)
            if result.timed_out or result.exit_code != 0:
                pytest.fail(
                    f'app.wait/app.state on the {writer} run did not answer cleanly '
                    f'(exit={result.exit_code}, timed_out={result.timed_out}):\n{result.output}'
                )
            lines = {
                line.split()[0]: line.split(None, 1)[1] if len(line.split(None, 1)) > 1 else ''
                for line in result.output.splitlines()
                if line.startswith(('STATE ', 'WAIT '))
            }
            for label in ('STATE', 'WAIT'):
                line = lines.get(label, '')
                code, _, detail = line.partition(' ')
                if code != OTHER_FAMILY_CODE:
                    pytest.fail(
                        f'app.{label.lower()} on the {writer} run answered {line!r}, '
                        f'not {OTHER_FAMILY_CODE}:\n{result.output}'
                    )
                if not _family_detail_matches(detail, writer, reader):
                    pytest.fail(
                        f'app.{label.lower()} refusal detail does not name '
                        f'{FAMILY_OF[writer]} and {FAMILY_OF[reader]}: {detail!r}'
                    )
            queue = _query(
                url,
                'SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = %s',
                (_run_uuid(run_id),),
            )
            assert queue == [(1,)], 'the reader app changed the task run'
        case 'schedule_fire':
            _execute(
                url,
                'UPDATE perennial.perennial_schedule_state s '
                "SET next_fire_at = now() - interval '1 hour' "
                'FROM perennial.perennial_schedule_names n '
                'WHERE n.schedule_name_id = s.schedule_name_id '
                "AND n.name = 'xlang_schedule'",
            )
            due = _query(
                url,
                'SELECT s.fire_count, s.last_fire_at FROM perennial.perennial_schedule_state s '
                'JOIN perennial.perennial_schedule_names n '
                'ON n.schedule_name_id = s.schedule_name_id '
                "WHERE n.name = 'xlang_schedule'",
            )
            assert due == [(0, None)], due
            result = _run(reader, url, ['worker'], timeout=REFUSAL_SECONDS)
            _assert_named_refusal(
                result,
                writer=writer,
                reader=reader,
                what='a due schedule firing',
            )
            after = _query(
                url,
                'SELECT s.fire_count, s.last_fire_at FROM perennial.perennial_schedule_state s '
                'JOIN perennial.perennial_schedule_names n '
                'ON n.schedule_name_id = s.schedule_name_id '
                "WHERE n.name = 'xlang_schedule'",
            )
            runs = _query(url, 'SELECT count(*) FROM perennial.perennial_task_runs')
            assert after == [(0, None)], 'the reader scheduler fired the due schedule'
            assert runs == [(0,)], 'the reader scheduler created a task run'
        case 'install_or_deploy':
            result = _run(reader, url, ['worker'], timeout=REFUSAL_SECONDS)
            _assert_named_refusal(
                result,
                writer=writer,
                reader=reader,
                what='a worker installing into the other family database',
            )
            family = _query(url, 'SELECT family FROM perennial.perennial_client_family')
            workers = _query(url, 'SELECT count(*) FROM perennial.perennial_workers')
            assert family == [(FAMILY_OF[writer],)], 'the install refusal changed the family'
            assert workers == [(1,)], 'the install refusal registered a worker'
            result = _run(reader, url, ['send'], timeout=REFUSAL_SECONDS)
            _assert_named_refusal(
                result,
                writer=writer,
                reader=reader,
                what='an app deploying its first write into the other family database',
            )
            runs = _query(url, 'SELECT count(*) FROM perennial.perennial_task_runs')
            assert runs == [(0,)], 'the app admission refusal wrote a task run'
        case other:
            raise AssertionError(f'unknown path {other}')


@pytest.mark.e2e
@pytest.mark.parametrize(('writer', 'reader'), READER_AND_WRITER_LANGUAGES)
@pytest.mark.parametrize('path', PATHS)
def test_a_client_of_another_language_is_refused_at_the_boundary(
    writer: str,
    reader: str,
    path: str,
    templates: dict[str, Template],
) -> None:
    template = templates[writer]
    name, url = _clone(template)
    try:
        _run_path(writer, reader, path, url)
    finally:
        _drop_database(name)
