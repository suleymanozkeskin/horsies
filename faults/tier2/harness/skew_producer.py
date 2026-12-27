"""Producer process helper run under libfaketime by the L8 and L12 rows.

Reads one JSON request from ``SKEW_REQUEST`` and prints one JSON result line.
Actions: ``send`` (plain or keyed, optional deadline-after seconds and wait).
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import perennial

from faults.tier1.app import instance
from faults.tier1.app.instance import fault_echo
from faults.tier2.app.instance import app, l8_hold_echo, l8_retryable_echo
from faults.tier1.harness.public_api import db_uuid_of, wait_task_detail


async def _send(req: dict[str, Any]) -> dict[str, Any]:
    payload = {'label': str(req.get('label', 'skew'))}
    if req.get('task') == 'l8_retryable':
        task = l8_retryable_echo
    elif req.get('task') == 'l8_hold':
        task = l8_hold_echo
        payload['seconds'] = float(req.get('hold_seconds', 7.0))
    else:
        task = fault_echo
    start_by: perennial.StartBy | None = None
    deadline_after = req.get('deadline_after_seconds')
    absolute_offset = req.get('absolute_deadline_offset_seconds')
    if absolute_offset is not None:
        start_by = perennial.FirstAttempt(
            datetime.now(timezone.utc) + timedelta(seconds=float(absolute_offset)),
        )
    elif deadline_after is not None:
        start_by = perennial.FirstAttempt(timedelta(seconds=float(deadline_after)))
    key_text = req.get('key')
    try:
        if key_text is None:
            outcome = await app.send(task, payload, start_by=start_by)
        else:
            keep = timedelta(seconds=float(req.get('keep_seconds', 60)))
            key = perennial.Once(str(key_text), keep=keep)
            outcome = await app.send_keyed(task, payload, key=key, start_by=start_by)
    except Exception as exc:  # noqa: BLE001 - report the error type and text to the test
        return {'kind': 'Raised', 'error': f'{type(exc).__name__}: {exc}'}

    result: dict[str, Any] = {'local_epoch': float(time.time())}
    match outcome:
        case perennial.Sent(run=run) | perennial.AlreadySent(run=run):
            already = isinstance(outcome, perennial.AlreadySent)
            result.update(kind='Sent', already_sent=already, task_id=db_uuid_of(run))
            if req.get('wait'):
                try:
                    detail = await wait_task_detail(app, run, timeout_s=float(req.get('wait_timeout_s', 30.0)))
                    waited = await app.wait(run, max_wait=timedelta(seconds=1))
                    result['detail_status'] = detail.task_row.status
                    result['attempt_count'] = len(detail.attempts)
                    match waited:
                        case perennial.Completed(value=value):
                            result['result'] = value
                        case perennial.NotCompleted(reason=reason):
                            result['not_completed'] = type(reason).__name__
                        case _:
                            result['wait_outcome'] = type(waited).__name__
                except Exception as exc:  # noqa: BLE001 - report wait failures as data
                    result['wait_error'] = f'{type(exc).__name__}: {exc}'
        case perennial.NotSent(reason=perennial.TransientError(code=code)):
            result.update(kind='NotSent', code=str(code.value), reason='TransientError')
        case perennial.NotSent(reason=perennial.DeployError(code=code)):
            result.update(kind='NotSent', code=str(code.value), reason='DeployError')
        case perennial.NotSent(reason=reason):
            result.update(kind='NotSent', code=str(reason), reason=type(reason).__name__)
        case perennial.MaybeSent(reason=reason, run=run) | perennial.MaybeKeyedSent(reason=reason, run=run):
            result.update(
                kind='MaybeSent',
                task_id=db_uuid_of(run),
                reason=type(reason).__name__,
                code=str(getattr(getattr(reason, 'code', None), 'value', '')),
            )
        case other:
            result.update(kind=type(other).__name__)
    return result


async def _main() -> int:
    req = json.loads(os.environ.get('SKEW_REQUEST', '{}'))
    action = req.get('action', 'send')
    if action == 'send':
        out = await _send(req)
    else:
        out = {'kind': 'UnknownAction', 'action': action}
    sys.stdout.write(json.dumps(out, sort_keys=True) + '\n')
    sys.stdout.flush()
    return 0


if __name__ == '__main__':
    sys.exit(asyncio.run(_main()))
