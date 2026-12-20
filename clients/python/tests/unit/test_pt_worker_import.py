# pyright: reportPrivateUsage=false
"""The import of the app by a worker: an import error stops the start with its text, and an app module that starts the
core while it is imported stops the start of the preload parent."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from horsies.core import cli as cli_mod

_PY_CLIENT_DIR = Path(__file__).resolve().parents[2]

_BOOM_MODULE = "raise RuntimeError('boom at import')\n"

_SENDING_MODULE = """
import asyncio
from datetime import timedelta
import horsies

@horsies.task(
    'pt_sends_at_import',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def task(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    return horsies.Ok(value)

app = horsies.AsyncHorsies.create(
    horsies.Definitions(tasks=(task,)),
    database=horsies.Database(url='postgresql://u@127.0.0.1:1/never_reached'),
    give_up_after=timedelta(seconds=1),
).value
asyncio.run(app.send(task, 'x'))
"""

# The preload parent reads its first frame from a socket; the script gives it the frame of a worker and reads the answer.
_PRELOAD_SCRIPT = """
import os, socket, sys
sys.path.insert(0, sys.argv[1])
import horsies._core as core
from horsies.core.worker import preload_main

parent, worker_end = socket.socketpair()
preload_main._read_init_frame = lambda sock: {'log_level': 'INFO'}
fd = os.dup(parent.fileno())
parent.close()
code = preload_main.run_preload_loop(fd, os.getpid(), sys.argv[2])
answer = worker_end.recv(65536)
refusal = core.encode_preload_refused(sys.argv[3])
print('EXIT_IS_BOOT_FAILED=' + str(code == core.protocol_numbers().boot_failed_exit_code))
print('ANSWER_IS_THE_REFUSAL=' + str(answer == refusal))
"""


def _preload_answer(modules: Path, locator: str, refusal_text: str) -> list[str]:
    res = subprocess.run(
        [sys.executable, '-c', _PRELOAD_SCRIPT, str(modules), locator, refusal_text],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f'the child failed:\n{res.stdout}\n{res.stderr}'
    return res.stdout.strip().splitlines()[-2:]


def test_a_preload_parent_refuses_to_start_when_the_import_of_the_app_raises_and_gives_the_text_of_the_error(
    tmp_path: Path,
) -> None:
    (tmp_path / 'pt_boom_app.py').write_text(_BOOM_MODULE)
    assert _preload_answer(tmp_path, 'pt_boom_app:app', 'app import failed: boom at import') == [
        'EXIT_IS_BOOT_FAILED=True',
        'ANSWER_IS_THE_REFUSAL=True',
    ]


def test_a_preload_parent_refuses_to_start_when_the_import_of_the_app_starts_the_core_by_a_send(tmp_path: Path) -> None:
    (tmp_path / 'pt_sending_app.py').write_text(textwrap.dedent(_SENDING_MODULE))
    assert _preload_answer(tmp_path, 'pt_sending_app:app', 'app import started the horsies core runtime') == [
        'EXIT_IS_BOOT_FAILED=True',
        'ANSWER_IS_THE_REFUSAL=True',
    ]


def test_the_worker_command_stops_with_the_module_import_failed_exit_code_and_prints_the_text_of_the_import_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / 'pt_boom_cli_app.py').write_text(_BOOM_MODULE)
    monkeypatch.syspath_prepend(str(tmp_path))  # pyright: ignore[reportUnknownMemberType]  # SAFETY: `syspath_prepend` of pytest is untyped
    assert (
        cli_mod.main(['worker', 'pt_boom_cli_app:app']) == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.MODULE_IMPORT_FAILED]
    )
    assert 'APP_IMPORT_RAISED: boom at import' in capsys.readouterr().err
