# clients/python/examples/acme/scenarios/chaos.py
"""Crash processes and watch the runs come back.

    uv run python -m examples.acme.scenarios chaos

`flaky_export` ends its own child process with `os._exit(1)`. The attempt ends
`ATTEMPT_CRASHED_ITS_CHILD_PROCESS` and the retry policy starts a new one. The
draw hashes the export id, so a crashing export crashes on each attempt until
no attempt is left.

The second drill is printed at the end: kill the worker with `kill -9`.
"""

from __future__ import annotations

from datetime import timedelta

from .. import simulate, tuning
from ..settings import DATABASE
from ..tasks.analytics import ExportInput, flaky_export
from . import WEB_BASE_URL, bullet, heading, run_url, say, send


def run() -> int:
    """Send the exports and print the kill drill."""
    heading('Acme Clothing: chaos')
    say(f'database: {DATABASE.database_name}  (resolved from {DATABASE.source})')

    heading(f'{tuning.CHAOS_EXPORT_COUNT} exports, some of which end their process')
    bullet(f'sent {tuning.CHAOS_EXPORT_SPACING_SECONDS} s apart')
    bullet('a crash ends only the child of that export')
    say()

    crashing = 0
    refused = 0
    for index in range(tuning.CHAOS_EXPORT_COUNT):
        export_id = f'EXP-{index:04d}'
        will_crash = simulate.draw(tuning.CHAOS_EXPORT_CRASH_RATE, export_id, 'crash')
        seconds = index * tuning.CHAOS_EXPORT_SPACING_SECONDS
        delay = timedelta(seconds=seconds) if seconds else None
        run_id = send(flaky_export, ExportInput(export_id=export_id), delay=delay)
        if run_id is None:
            refused += 1
            continue
        crashing += 1 if will_crash else 0
        say(
            f'{export_id}  +{seconds:3d}s  {"CRASHES" if will_crash else "clean"}'
            f'  ->  {run_url(run_id)}'
        )

    say()
    say(f'{crashing} of {tuning.CHAOS_EXPORT_COUNT - refused} sent exports will end their child process')

    heading('what to watch')
    bullet(f'{WEB_BASE_URL}  the web UI')
    bullet('Tasks: open a crashing export and read its attempts')

    heading('the kill -9 drill')
    bullet('1. start steady in another terminal and let some orders start')
    bullet('2. find the worker:   pgrep -f "horsies worker examples.acme"')
    bullet('3. kill it:           kill -9 <pid>')
    bullet('4. the Workers page shows that the worker stops to report')
    bullet('5. restart it:        uv run horsies worker examples.acme.app:app')
    bullet('6. a claimed run that did not start runs on the new worker')
    bullet('7. a running attempt is lost and retries by its retry policy')
    if refused:
        say(f'{refused} exports were not sent')
        return 1
    return 0
