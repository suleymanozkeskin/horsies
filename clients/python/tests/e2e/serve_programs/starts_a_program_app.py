"""An app of `perennial worker` whose task starts another program, which serves an app of its own. The task ends the
program when its stop file exists."""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import perennial
from tests import environment


@dataclass(frozen=True)
class ProgramToRun:
    """The script to start, the database that its app serves, the file of its output, and the file that ends it."""

    script: str
    database_url: str
    output_file: str
    stop_file: str


@perennial.task(
    'sp_run_program',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=180),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(1),
)
def run_program(attempt: perennial.Attempt, program: ProgramToRun) -> perennial.TaskResult[int]:
    """Runs the program with the environment of this child, and gives its exit code."""
    _ = attempt
    with pathlib.Path(program.output_file).open('w', encoding='utf-8') as output:
        started = subprocess.Popen(
            [sys.executable, program.script],
            env={**os.environ, 'DATABASE_URL': program.database_url},
            stdout=output,
            stderr=subprocess.STDOUT,
        )
        while started.poll() is None and not pathlib.Path(program.stop_file).exists():
            time.sleep(0.1)
        started.terminate()
        return perennial.Ok(started.wait(timeout=20))


DEFINITIONS = perennial.Definitions(tasks=(run_program,))


def _build_app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker('starts-a-program', isolated=perennial.IsolatedProcesses(count=1)),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'app':
            return _build_app()
        case _:
            raise AttributeError(name)
