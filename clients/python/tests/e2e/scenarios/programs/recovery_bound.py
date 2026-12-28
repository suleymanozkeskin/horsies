# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-09: one task that stands at the gate `bound:<label>` and has no retry, so the loss of its worker ends it.

`app` is the worker app (locator `tests.e2e.scenarios.programs.recovery_bound:app`). The worker profile is the one of
every scenario (`mixed_worker`): beat 1 s, self_stop_after 3 s, liveness_margin 1 s, claim lease 3 s.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Any, Final

import perennial
from tests.e2e.scenarios.programs.common import Mode, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

BOUND_STAGE: Final = 'bound'
ISOLATED_PROCESSES: Final = 2


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    hold: perennial.Task[Label, Done, Any]


@functools.cache
def program() -> Program:
    hold = gated_task('flt09_hold', BOUND_STAGE, Mode.ISOLATED, cooperative=False)
    return Program(definitions=perennial.Definitions(tasks=(hold,)), hold=hold)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app':
        return worker_app(program().definitions, mixed_worker('flt09', isolated=ISOLATED_PROCESSES, shared_seats=2))
    raise AttributeError(name)
