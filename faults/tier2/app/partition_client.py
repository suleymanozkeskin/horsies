"""Public-client helper for the partition boundary row, run under libfaketime.

The runner container is not libfaketime-preloaded while the database clock is
stepped by days, so its client calls would refuse with CLIENT_CLOCK_SKEW_TOO_LARGE.
This module runs as a subprocess with ``LD_PRELOAD`` and
``FAKETIME_TIMESTAMP_FILE`` pointing at the database clock's offset file, so the
client UUIDv7 times match the stepped database clock. It prints one JSON line.
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import timedelta
import time
from typing import Any

import perennial

from faults.tier1.app import instance as tier1_instance
from faults.tier1.harness.public_api import (
    db_uuid_of,
    read_task_detail,
    read_workflow_detail,
    wait_task_detail,
    wait_workflow_handle_detail,
)
from faults.tier2.app import partition_instance

HEALTHCHECK_SLICE_MS = 2_000
HEALTHCHECK_TIMEOUT_S = 20.0
POLL_S = 0.2


async def _healthcheck() -> dict[str, Any]:
    app = partition_instance.app
    deadline = time.monotonic() + HEALTHCHECK_TIMEOUT_S
    last: object = None
    while time.monotonic() < deadline:
        sent = await app.send(tier1_instance.fault_healthcheck, {})
        if isinstance(sent, perennial.Sent):
            remaining_ms = max(200, int((deadline - time.monotonic()) * 1_000))
            read = await app.wait(
                sent.run,
                max_wait=timedelta(milliseconds=min(HEALTHCHECK_SLICE_MS, remaining_ms)),
            )
            if isinstance(read, perennial.Completed):
                return {'ok': True}
            last = read
        else:
            last = sent
        await asyncio.sleep(POLL_S)
    return {'ok': False, 'detail': repr(last)}


async def _start_graph(run_id: str, label: str, gate: str) -> dict[str, Any]:
    outcome = await partition_instance.app.start(
        partition_instance.partition_held_graph,
        partition_instance.PartitionHeldInput(run_id=run_id, label=label, gate=gate),
    )
    if isinstance(outcome, perennial.Started):
        return {'started': True, 'workflow_id': db_uuid_of(outcome.run)}
    return {'started': False, 'detail': repr(outcome)}


async def _read_workflow(workflow_id: str) -> dict[str, Any]:
    detail = await read_workflow_detail(partition_instance.app, workflow_id)
    return {
        'exists': detail is not None,
        'status': detail.run.status if detail is not None else None,
    }


async def _wait_workflow(workflow_id: str, timeout_s: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        detail = await read_workflow_detail(partition_instance.app, workflow_id)
        if detail is not None and detail.run.status != 'ACTIVE':
            return {'completed': True, 'status': detail.run.status}
        await asyncio.sleep(POLL_S)
    detail = await read_workflow_detail(partition_instance.app, workflow_id)
    return {
        'completed': False,
        'status': detail.run.status if detail is not None else None,
    }


async def _read_task(task_id: str) -> dict[str, Any]:
    detail = await read_task_detail(partition_instance.app, task_id)
    return {
        'exists': detail is not None,
        'status': detail.task_row.status if detail is not None else None,
    }


async def _wait_task(task_id: str, timeout_s: float) -> dict[str, Any]:
    try:
        detail = await wait_task_detail(partition_instance.app, task_id, timeout_s=timeout_s)
    except TimeoutError:
        return {'completed': False, 'status': None}
    return {'completed': True, 'status': detail.task_row.status}


async def _run(argv: list[str]) -> dict[str, Any]:
    match argv:
        case ['healthcheck']:
            return await _healthcheck()
        case ['start_graph', run_id, label, gate]:
            return await _start_graph(run_id, label, gate)
        case ['read_workflow', workflow_id]:
            return await _read_workflow(workflow_id)
        case ['wait_workflow', workflow_id, timeout_s]:
            return await _wait_workflow(workflow_id, float(timeout_s))
        case ['read_task', task_id]:
            return await _read_task(task_id)
        case ['wait_task', task_id, timeout_s]:
            return await _wait_task(task_id, float(timeout_s))
        case _:
            raise SystemExit(f'partition_client: unknown action {argv!r}')


def main() -> int:
    result = asyncio.run(_run(sys.argv[1:]))
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
