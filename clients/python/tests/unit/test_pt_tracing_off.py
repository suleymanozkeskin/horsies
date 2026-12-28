"""An app with no tracing setting loads no OpenTelemetry module, works where OpenTelemetry is not installed, and looks for it once."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

_PY_CLIENT_DIR = Path(__file__).resolve().parents[2]

# A finder that refuses every import of `opentelemetry`, as an interpreter without the extra would.
_BLOCK_OPENTELEMETRY = """
import sys

class _Blocker:
    def find_spec(self, name, path=None, target=None):
        if name == 'opentelemetry' or name.startswith('opentelemetry.'):
            raise ImportError('opentelemetry is not installed')
        return None

sys.modules.pop('opentelemetry', None)
sys.meta_path.insert(0, _Blocker())
try:
    import opentelemetry.metrics
except ImportError:
    print('BLOCKED')
else:
    raise SystemExit('the finder did not block opentelemetry')
"""

_BUILD_AN_APP = """
from datetime import timedelta
import perennial

@perennial.task(
    'pt_echo',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def echo(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    return perennial.Ok(value)

created = perennial.AsyncPerennial.create(
    perennial.Definitions(tasks=(echo,)), database=perennial.Database(url='postgresql://u@127.0.0.1:55433/never_used')
)
assert isinstance(created, perennial.Ok), created
"""

_PRINT_OPENTELEMETRY_MODULES = "print('MODULES=' + ','.join(sorted(m for m in sys.modules if m.startswith('opentelemetry'))))"


def _run(code: str) -> str:
    res = subprocess.run(
        [sys.executable, '-c', code],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f'the child failed:\n{res.stdout}\n{res.stderr}'
    return res.stdout


@pytest.mark.parametrize('blocked', [False, True], ids=['extra_installed', 'extra_not_installed'])
def test_perennial_imports_and_builds_an_app_with_no_tracing_setting_and_loads_no_opentelemetry_module(
    blocked: bool,
) -> None:
    code = ('import sys\n' + _BLOCK_OPENTELEMETRY if blocked else 'import sys\n') + _BUILD_AN_APP + _PRINT_OPENTELEMETRY_MODULES
    lines = _run(code).strip().splitlines()
    assert lines[-1] == 'MODULES='
    assert (lines[0] == 'BLOCKED') is blocked


# Counts each search of the import path for an OpenTelemetry module. It stands first, so it sees each one.
_COUNT_OPENTELEMETRY_SEARCHES = """
class _Counter:
    searched = []

    def find_spec(self, name, path=None, target=None):
        if name == 'opentelemetry' or name.startswith('opentelemetry.'):
            self.searched.append(name)
        return None

sys.meta_path.insert(0, _Counter())
"""

_SEND_AGAIN_AND_AGAIN = """
import asyncio
import json
import uuid
from perennial._app_calls import AsyncNoWaitApp
from perennial._blocking_calls import NoWaitApp

REPLY = (
    True,
    json.dumps({'answer': {'item': {
        'kind': 'sent', 'run': str(uuid.uuid4()), 'due_at': 0, 'route_id': 1, 'limit': {'kind': 'unlimited'},
    }}}).encode(),
    b'',
)

class _Wire:
    def run_wire_blocking(self, meta, values):
        return REPLY

    async def run_wire_async(self, meta, values):
        return REPLY

async def send_async():
    assert isinstance(await AsyncNoWaitApp(_Wire()).send(echo, 'a'), perennial.Sent)

def send_blocking():
    assert isinstance(NoWaitApp(_Wire()).send(echo, 'a'), perennial.Sent)

send_blocking()
print('FIRST=' + str(len(_Counter.searched)))
_Counter.searched.clear()
for _ in range(5):
    send_blocking()
    asyncio.run(send_async())
print('LATER=' + ','.join(_Counter.searched))
"""


@pytest.mark.parametrize('blocked', [False, True], ids=['extra_installed', 'extra_not_installed'])
def test_only_the_first_send_of_a_process_looks_for_opentelemetry(blocked: bool) -> None:
    code = 'import sys\n' + (_BLOCK_OPENTELEMETRY if blocked else '')
    lines = _run(code + _COUNT_OPENTELEMETRY_SEARCHES + _BUILD_AN_APP + _SEND_AGAIN_AND_AGAIN).strip().splitlines()
    first, later = lines[-2:]
    assert first.startswith('FIRST=') and first != 'FIRST=0', 'the counter did not see the search of the first send'
    assert later == 'LATER='
