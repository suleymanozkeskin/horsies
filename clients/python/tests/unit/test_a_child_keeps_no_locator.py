"""A child of `horsies worker <app>` reads the locator of the app and removes it from its environment before it loads the
app. A program that a task body starts inherits that environment: a locator in it would make the children of that program
serve this app and not their own. No database and no worker: the first step after the arguments only prints the variable."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

from horsies.core.settings import APP_LOCATOR_VARIABLE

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
