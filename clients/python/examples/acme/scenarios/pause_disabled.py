# clients/python/examples/acme/scenarios/pause_disabled.py
"""Pause the schedules that must not fire on their own.

    uv run python -m examples.acme.scenarios pause-disabled

Run it once, after the first worker start. A pause stays in the database across
restarts, until someone resumes the schedule.
"""

from __future__ import annotations

from perennial import AlreadyInTargetState, Applied, MaybeApplied, NotApplied

from ..app import app
from ..definitions import DISABLED_SCHEDULE_NAMES
from . import bullet, heading, say


def run() -> int:
    """Pause each disabled schedule. Returns a process exit code."""
    heading('Acme Clothing: pause disabled schedules')
    failed = 0
    for name in DISABLED_SCHEDULE_NAMES:
        match app.schedules.pause(name, reason='disabled in the Acme showcase'):
            case Applied():
                bullet(f'{name}: paused')
            case AlreadyInTargetState():
                bullet(f'{name}: was paused already')
            case NotApplied(reason):
                bullet(f'{name}: not paused: {reason.code}')
                failed += 1
            case MaybeApplied():
                bullet(f'{name}: reply lost, run this scenario again')
                failed += 1
    if failed:
        say('start a worker first, then run this scenario again')
        return 1
    return 0
