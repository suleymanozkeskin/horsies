# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Smallest program for the WRK-01 finding: a task reports the interpreter flags of its child process."""

from __future__ import annotations

import functools
import sys
from dataclasses import dataclass

import perennial
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, mixed_worker, worker_app


@dataclass(frozen=True)
class ProbeIn:
    label: str


@dataclass(frozen=True)
class Facts:
    dev_mode: bool
    warning: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    options_probe: perennial.Task[ProbeIn, Facts, None]


@functools.cache
def program() -> Program:
    @perennial.task('wrk01_options_probe', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
    async def options_probe(attempt: perennial.AsyncAttempt, value: ProbeIn) -> perennial.TaskResult[Facts]:
        _ = (attempt, value)
        warning = 'default' if 'default' in sys.warnoptions else ''
        return perennial.Ok(Facts(dev_mode=bool(sys.flags.dev_mode), warning=warning))

    definitions = perennial.Definitions(tasks=(options_probe,))
    return Program(definitions=definitions, options_probe=options_probe)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_shared_async':
        worker = mixed_worker('wrk01-options-probe', isolated=2, shared_seats=4)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
