"""A send from an app with no tracing setting works where OpenTelemetry is not installed and loads no OpenTelemetry module."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

_PY_CLIENT_DIR = Path(__file__).resolve().parents[2]

_SCRIPT = """
import asyncio
import sys
from datetime import timedelta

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
    pass
else:
    raise SystemExit('the finder did not block opentelemetry')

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

async def main(url):
    defs = perennial.Definitions(tasks=(echo,))
    created = await perennial.TestRuntime.create(defs, url=url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        sent = await rt.app.send(echo, 'hello')
        assert isinstance(sent, perennial.Sent), sent
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, perennial.Ok), idle
        ended = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        print('END=' + repr(ended))

asyncio.run(main(sys.argv[1]))
print('MODULES=' + ','.join(sorted(m for m in sys.modules if m.startswith('opentelemetry'))))
"""


@pytest.mark.integration
def test_a_send_with_no_tracing_setting_runs_without_opentelemetry_and_loads_no_module_of_it(db_url: str) -> None:
    res = subprocess.run(
        [sys.executable, '-c', _SCRIPT, db_url],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f'the child failed:\n{res.stdout}\n{res.stderr}'
    lines = res.stdout.strip().splitlines()
    assert lines[-2] == "END=Completed(value='hello')", lines
    assert lines[-1] == 'MODULES=', lines
