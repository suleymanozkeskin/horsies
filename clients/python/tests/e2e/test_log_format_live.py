"""Live workers of a user program with `Telemetry(logs=...)`.

- `JSON`: the worker process and its children write each core record as one JSON line on stderr, with the keys and the
  value forms of the lines of the Rust and TypeScript clients. Python `logging` gets no core record; the program's own
  records still reach its own handler.
- `TEXT`: the core records go to Python `logging`, as before; no line is JSON.
"""

from __future__ import annotations

import json
import pathlib
import re
from typing import cast

import pytest

from tests.e2e import test_task_processes_live as helpers
from tests.e2e.serve_programs import serve_logs_script, serve_tasks
from tests.e2e.test_serve_from_user_program_live import facts_of_each_seat, program_worker
from tests.e2e.test_six_programs_live_worker import producer, wait_for_live_worker

_PROGRAM = str(pathlib.Path(__file__).resolve().parent / 'serve_programs' / 'serve_logs_script.py')

JSON_LINE_KEYS = [
    'ts',
    'level',
    'logger',
    'message',
    'process',
    'workflow_run_id',
    'step_seq',
    'wake_up_generation',
    'task_run_id',
    'attempt',
    'worker_id',
    'trace_id',
    'span_id',
    'exc',
]
"""The keys of a JSON log line, in order: the keys of the core lines (`core/src/telemetry/logs.rs`)."""

_TIME_FORM = re.compile(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}\+00:00$')
"""The form of `ts`: UTC with microseconds and the offset `+00:00`."""

_READY_MESSAGE = 'worker child processes ready'
"""The start of the INFO record of the worker parent when its children are ready (`horsies.worker`)."""

_HANDLER_FAILED = "event handler 'py_notice_1' failed"
"""The start of the ERROR record of the handler child for the first failure of the refusing event handler."""

_HANDLER_LINE_SECONDS = 30
"""The handler child logs the failure after the first event that it hands to the handler: well inside this bound."""


def _stderr_lines(log_dir: pathlib.Path) -> list[str]:
    return (log_dir / 'err.log').read_text(encoding='utf-8').splitlines()


def _json_lines(log_dir: pathlib.Path) -> list[dict[str, object]]:
    """The lines of stderr that hold one JSON object, parsed."""
    parsed: list[dict[str, object]] = []
    for line in _stderr_lines(log_dir):
        if line.startswith('{'):
            value = cast('object', json.loads(line))
            assert isinstance(value, dict), line
            # SAFETY: the keys of a JSON object are texts; each assertion reads a value with its own check.
            parsed.append(cast('dict[str, object]', value))
    return parsed


def _has_handler_failure_line(log_dir: pathlib.Path) -> bool:
    return any(_HANDLER_FAILED in line for line in _stderr_lines(log_dir))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_json_logs_write_each_core_record_of_the_worker_and_of_a_child_as_one_json_line(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with program_worker([_PROGRAM], db_url, tmp_path, extra_env={'SERVE_PROGRAM_LOGS': 'JSON'}) as worker:
        async with producer(serve_tasks.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app, timeout_s=60)
            await facts_of_each_seat(app)
            await helpers.until(
                lambda: _has_handler_failure_line(tmp_path),
                seconds=_HANDLER_LINE_SECONDS,
                what='the handler child logged the failure of the event handler',
            )
    lines = _json_lines(tmp_path)
    assert lines, _stderr_lines(tmp_path)
    for line in lines:
        assert list(line) == JSON_LINE_KEYS, line
        assert isinstance(line['ts'], str) and _TIME_FORM.match(line['ts']), line
        assert isinstance(line['logger'], str) and line['logger'].startswith('horsies.'), line
        assert isinstance(line['process'], int), line
        assert line['exc'] is None, line
    ready = [line for line in lines if str(line['message']).startswith(_READY_MESSAGE)]
    assert [(line['level'], line['logger'], line['process']) for line in ready] == [
        ('INFO', 'horsies.worker', worker.pid)
    ], ready
    failed = [line for line in lines if str(line['message']).startswith(_HANDLER_FAILED)]
    assert failed and all(line['process'] != worker.pid for line in failed), failed
    assert failed[0]['level'] == 'ERROR' and failed[0]['logger'] == 'horsies.worker', failed
    text = _stderr_lines(tmp_path)
    handler_prefix = serve_logs_script.PROGRAM_HANDLER_PREFIX
    assert not [line for line in text if line.startswith(f'{handler_prefix} horsies.')], text
    program_line = f'{handler_prefix} {serve_logs_script.PROGRAM_LOGGER} {serve_logs_script.PROGRAM_RECORD}'
    assert program_line in text, text


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_text_logs_hand_the_core_records_to_python_logging_and_write_no_json_line(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with program_worker([_PROGRAM], db_url, tmp_path, extra_env={'SERVE_PROGRAM_LOGS': 'TEXT'}):
        async with producer(serve_tasks.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app, timeout_s=60)
            await facts_of_each_seat(app)
    text = _stderr_lines(tmp_path)
    assert _json_lines(tmp_path) == [], text
    handler_prefix = serve_logs_script.PROGRAM_HANDLER_PREFIX
    assert [line for line in text if line.startswith(f'{handler_prefix} horsies.worker {_READY_MESSAGE}')], text
    program_line = f'{handler_prefix} {serve_logs_script.PROGRAM_LOGGER} {serve_logs_script.PROGRAM_RECORD}'
    assert program_line in text, text
