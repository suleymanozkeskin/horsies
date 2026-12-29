"""The app module that ``prepare.apply_schema`` boots briefly to install the
0.9.0 schema, create the ``forever`` retention class partitions, and register
every task and workflow of the measurement harness."""

from __future__ import annotations

import logging
from datetime import timedelta

from perennial import (
    Database,
    Definitions,
    Err,
    Perennial,
    IsolatedProcesses,
    Ok,
    Worker,
    WorkflowPolicy,
)

from crossclient.perf.public_calls import (
    perf_public_send,
    perf_public_workflow,
    perf_public_workflow_node,
)
from crossclient.perf.scenarios import perf_ballast_task
from crossclient.perf.worker_drain import drain_dsn_from_environment, perf_drain_noop

logging.getLogger('perennial').setLevel(logging.WARNING)


def _build_prepare_app() -> Perennial:
    defs = Definitions(
        tasks=(
            perf_ballast_task,
            perf_public_send,
            perf_public_workflow_node,
            perf_drain_noop,
        ),
        workflows=(perf_public_workflow,),
    )
    created = Perennial.create(
        defs,
        database=Database(url=drain_dsn_from_environment()),
        worker=Worker(
            'perf-prepare',
            isolated=IsolatedProcesses(count=1),
            workflows=WorkflowPolicy(
                wake_up_crash_limit=3,
                wake_up_time_limit=timedelta(seconds=30),
                wake_up_time_slice=timedelta(seconds=10),
                linger=timedelta(seconds=0),
            ),
        ),
    )
    match created:
        case Ok(value=app):
            return app
        case Err(error=invalid):
            raise RuntimeError(f'Perennial.create refused in prepare_app: {invalid}')


app = _build_prepare_app()
