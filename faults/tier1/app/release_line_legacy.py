"""Redesigned task and command used by the release-line row fixtures.

The old 0.8.2 release-line rows are retired from the current manifest. This module keeps the task name for the
remaining row harness and uses the redesigned public API.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import timedelta
from typing import Any, Final

import horsies

from faults.tier1.app.config import build_app_config

LEGACY_TASK_NAME: Final = 'fault_rl_legacy_echo'
LEGACY_RESULT_PREFIX: Final = 'rl_legacy_ok:'
LEGACY_WAIT_MS: Final = 30_000
DEFAULT_DB_URL: Final = 'postgresql://horsies:horsies@postgres:5432/horsies_faults'


@horsies.task(
    LEGACY_TASK_NAME,
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=60),
)
def fault_rl_legacy_echo(attempt: horsies.Attempt, payload: dict[str, Any]) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'{LEGACY_RESULT_PREFIX}{payload.get("label", "")}')


definitions = horsies.Definitions(tasks=(fault_rl_legacy_echo,), workflows=())


def _build_app() -> horsies.AsyncHorsies:
    cfg = build_app_config()
    worker = horsies.Worker(
        'rl-legacy',
        isolated=horsies.IsolatedProcesses(count=1),
    )
    created = horsies.AsyncHorsies.create(
        definitions,
        database=cfg.database,
        worker=worker,
        telemetry=cfg.telemetry,
    )
    if not isinstance(created, horsies.Ok):
        raise RuntimeError(f'release-line legacy app create refused: {created.error}')
    return created.value


app = _build_app()


async def _send_and_wait_async(label: str) -> int:
    report: dict[str, object] = {
        'task_id': None,
        'sent': False,
        'succeeded': False,
        'value': None,
        'error': None,
    }
    async with app:
        sent = await app.send(fault_rl_legacy_echo, {'label': label})
        if not isinstance(sent, horsies.Sent):
            report['error'] = f'send: {sent!r}'
            print(json.dumps(report))
            return 1
        run = sent.run
        report['task_id'] = str(run.id)
        report['sent'] = True
        waited = await app.wait(run, max_wait=timedelta(milliseconds=LEGACY_WAIT_MS))
        match waited:
            case horsies.Completed(value=value):
                report['value'] = value
                report['succeeded'] = value == f'{LEGACY_RESULT_PREFIX}{label}'
            case _:
                report['error'] = f'wait: {waited!r}'
    print(json.dumps(report))
    return 0 if report['succeeded'] else 1


def _send_and_wait(label: str) -> int:
    """Send one task for ``label`` and wait for it; print the JSON report."""
    return asyncio.run(_send_and_wait_async(label))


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
