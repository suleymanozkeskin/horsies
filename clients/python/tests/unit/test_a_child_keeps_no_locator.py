"""A program that the code of an app starts never sees the locator of that app in its environment: a locator there would
make the children of the program serve this app and not their own. `horsies worker` keeps the locator in its process, and
a child removes a locator that a user set by hand before it loads the app. No database and no worker is needed."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from horsies.core import cli
from horsies.core.settings import APP_LOCATOR_VARIABLE, app_locator_of_this_process

_PROGRAM = """
import os, sys
from horsies.core.worker import {module} as entry

def show(*given):
    sys.stdout.write(repr((given, os.environ.get('{variable}'))))
    sys.stdout.flush()
    os._exit(0)

entry.{first_step} = show
entry.main(['3', '1'])
"""


_MODULE_THAT_STARTS_A_PROGRAM = """
import subprocess, sys
from horsies.core.settings import app_locator_of_this_process

READS_THE_VARIABLE = "import os, sys; sys.stdout.write(repr(os.environ.get('{variable}')))"
SEEN_BY_THE_PROGRAM = subprocess.run([sys.executable, '-c', READS_THE_VARIABLE], capture_output=True, text=True).stdout
KEPT_IN_THE_PROCESS = app_locator_of_this_process()
app = None
"""


def test_a_program_that_the_app_module_starts_at_its_import_by_horsies_worker_sees_no_locator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(APP_LOCATOR_VARIABLE, raising=False)
    monkeypatch.syspath_prepend(str(tmp_path))  # pyright: ignore[reportUnknownMemberType]  # SAFETY: `syspath_prepend` of pytest is untyped
    locator = 'module_that_starts_a_program:app'
    (tmp_path / 'module_that_starts_a_program.py').write_text(
        _MODULE_THAT_STARTS_A_PROGRAM.format(variable=APP_LOCATOR_VARIABLE), encoding='utf-8'
    )
    # The variable of the locator is no app: the command imports the module and then refuses it, with no worker.
    assert cli.main(['worker', locator]) == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]
    module = sys.modules['module_that_starts_a_program']
    assert (module.SEEN_BY_THE_PROGRAM, module.KEPT_IN_THE_PROCESS) == ('None', locator)
    assert app_locator_of_this_process() is None


@pytest.mark.parametrize(
    ('module', 'first_step', 'given'),
    [('child_main', 'load_app_object', ('package.module:app',)), ('preload_main', 'run_preload_loop', (3, 1, 'package.module:app'))],
    ids=['child', 'preload-parent'],
)
def test_a_child_process_reads_the_locator_and_removes_it_from_its_environment(
    module: str, first_step: str, given: tuple[object, ...]
) -> None:
    program = _PROGRAM.format(module=module, first_step=first_step, variable=APP_LOCATOR_VARIABLE)
    ran = subprocess.run(
        [sys.executable, '-c', program],
        env={**os.environ, APP_LOCATOR_VARIABLE: 'package.module:app'},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert ran.stdout == repr((given, None)), ran.stderr
