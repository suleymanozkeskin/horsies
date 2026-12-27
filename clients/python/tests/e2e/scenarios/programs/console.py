# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario OBS-01: the worker app of the CMP-01 program (the shared async plan) with two notice handlers.

The first handler raises on every event; the second appends one line for each event it receives to the file that the
environment variable `PERENNIAL_E2E_OBS01_NOTICES` names: the event type, the run id when the event has one. The raising
handler is registered first, so that a handler that fails sits in front of the one that records.

`app_shared_async` is the worker app.
"""

from __future__ import annotations

from typing import Final

import perennial
from tests.e2e.scenarios.programs.common import Mode, mixed_worker, worker_app
from tests.e2e.scenarios.programs.fulfilment import ISOLATED_PROCESSES, SEATS_PER_SHARED_PROCESS, program, uniform
from tests import environment

NOTICES_VARIABLE: Final = 'PERENNIAL_E2E_OBS01_NOTICES'
RAISED_TEXT: Final = 'the notice handler that raises'


def raising_handler(event: perennial.FeedEvent) -> None:
    raise RuntimeError(RAISED_TEXT)


def recording_handler(event: perennial.FeedEvent) -> None:
    run_id = getattr(event, 'run_id', None)
    with open(environment.required_variable(NOTICES_VARIABLE), 'a', encoding='utf-8') as notices:
        notices.write(f'{type(event).__name__} {run_id.to_text() if run_id is not None else "-"}\n')


def _app() -> perennial.AsyncPerennial:
    plan = uniform(Mode.SHARED_ASYNC)
    worker = mixed_worker('obs01', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    app = worker_app(program(plan).definitions, worker)
    app.ops.on_notice(raising_handler)
    app.ops.on_notice(recording_handler)
    return app


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_shared_async':
        return _app()
    raise AttributeError(name)
