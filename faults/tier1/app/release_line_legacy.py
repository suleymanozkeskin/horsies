"""Horsies 0.8.2 app of row L31 (workers of a build before the release line).

It runs only in the 0.8.2 venv of the harness image
(``/opt/release-line/v0-8-2``) and uses only the 0.8.2 API: no outage
tolerance, no key horizon. A worker runs
``horsies worker faults.tier1.app.release_line_legacy:app --profile rl-legacy``
with the row's ``FAULT_DB_URL``.

``python -m faults.tier1.app.release_line_legacy send-and-wait --label <l>``
sends one task through the 0.8.2 client and waits for its result; it prints
one JSON object (``{"task_id", "sent", "succeeded", "value", "error"}``) and
exits 0 when the task succeeded with the expected value, else 1.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Final

from pydantic import SecretStr

from horsies import (
    AppConfig,
    Horsies,
    IsolatedChildren,
    Ok,
    PostgresConfig,
    Result,
    Succeeded,
    TaskError,
    WorkerProfile,
    is_ok,
)

from faults.tier1.harness.release_line import LEGACY_PROFILE

LEGACY_TASK_NAME: Final = 'fault_rl_legacy_echo'
LEGACY_RESULT_PREFIX: Final = 'rl_legacy_ok:'
LEGACY_WAIT_MS: Final = 30_000
DEFAULT_DB_URL: Final = 'postgresql://horsies:horsies@postgres:5432/horsies_faults'

app = Horsies(
    AppConfig(
        database=PostgresConfig(
            database_url=SecretStr(os.environ.get('FAULT_DB_URL', DEFAULT_DB_URL)),
        ),
        worker_profiles={LEGACY_PROFILE: WorkerProfile(isolated=IsolatedChildren(count=1))},
    ),
)


@app.task(name=LEGACY_TASK_NAME)
def fault_rl_legacy_echo(*, label: str) -> Result[str, TaskError]:
    return Ok(f'{LEGACY_RESULT_PREFIX}{label}')


def _send_and_wait(label: str) -> int:
    """Send one task for ``label`` and wait for it; print the JSON report."""
    report: dict[str, object] = {
        'task_id': None,
        'sent': False,
        'succeeded': False,
        'value': None,
        'error': None,
    }
    sent = fault_rl_legacy_echo.send(label=label)
    if not is_ok(sent):
        report['error'] = f'send: {sent.err_value!r}'
        print(json.dumps(report))
        return 1
    handle = sent.ok_value
    report['task_id'] = str(handle.task_id)
    report['sent'] = True
    read = handle.get(wait_ms=LEGACY_WAIT_MS)
    match read:
        case Ok(ok_value=Succeeded(value=value)):
            report['value'] = value
            report['succeeded'] = value == f'{LEGACY_RESULT_PREFIX}{label}'
        case _:
            report['error'] = f'read: {read!r}'
    print(json.dumps(report))
    return 0 if report['succeeded'] else 1


def main() -> int:
    parser = argparse.ArgumentParser(prog='release_line_legacy')
    sub = parser.add_subparsers(dest='command', required=True)
    send = sub.add_parser('send-and-wait')
    send.add_argument('--label', required=True)
    args = parser.parse_args()
    match args.command:
        case 'send-and-wait':
            return _send_and_wait(str(args.label))
        case _:
            parser.error(f'unknown command {args.command!r}')
            return 2


if __name__ == '__main__':
    sys.exit(main())
