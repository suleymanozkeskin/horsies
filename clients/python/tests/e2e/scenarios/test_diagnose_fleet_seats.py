"""DIAGNOSTIC, never landed: the fleet of FLT-10 with no kill. How long does a healthy worker hold no step while steps wait?"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime

import psycopg
import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id
from tests.e2e.scenarios.programs import fleet_churn as fc
from tests.e2e.scenarios.test_flt_10_fleet_churn import LABELS, LOCATORS

BOUND_S = 300.0


def longest_empty(spans: list[tuple[datetime, datetime]], first: datetime, last: datetime) -> float:
    """The longest part of `first`..`last` that no span covers, in seconds."""
    longest, covered_to = 0.0, first
    for begin, end in sorted(spans):
        if begin > covered_to:
            longest = max(longest, (min(begin, last) - covered_to).total_seconds())
        covered_to = max(covered_to, end)
        if covered_to >= last:
            return longest
    return max(longest, (last - covered_to).total_seconds())


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_how_long_a_healthy_worker_holds_no_step(scenario: Scenario) -> None:
    prog, url = fc.program(), scenario.url
    kinds = {'mixed1': 'mixed', 'mixed2': 'mixed', 'isolated': 'isolated', 'shared': 'shared'}
    workers = {name: scenario.workers.start(LOCATORS[kind], name=name) for name, kind in kinds.items()}
    owner: dict[int, str] = {}
    async with open_app(prog.definitions, url) as app:
        for worker in workers.values():
            await live_worker_id(app, worker.pid)
        for label in LABELS:
            started = await when_range_open(lambda label=label: app.start(prog.churn, fc.ChurnIn(label=label)))
            assert isinstance(started, perennial.Started), started
        deadline = time.monotonic() + BOUND_S
        while True:
            for name, worker in workers.items():
                owner.update({process.pid: name for process in worker.descendants()})
            with psycopg.connect(url, autocommit=True) as connection:
                done = connection.execute("SELECT count(*) FROM e2e_effects WHERE effect = 'step'").fetchone()
            if done is not None and done[0] >= fc.TOTAL_STEPS:
                break
            assert time.monotonic() < deadline, f'{done} steps in {BOUND_S} s'
            await asyncio.sleep(0.5)
        placement = await app.tasks.state('flt10_step')
        alive = {name: worker.alive() for name, worker in workers.items()}
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            "SELECT s.pid, s.started_at, e.applied_at, s.attempt FROM e2e_body_starts s "
            "JOIN e2e_effects e ON e.key = s.key AND e.effect = 'step' WHERE s.body = 'step' ORDER BY s.started_at",
        ).fetchall()
    first, last = rows[fc.STEP_QUEUE_CAP - 1][1], rows[-1][1]
    spans: dict[str, list[tuple[datetime, datetime]]] = {name: [] for name in [*workers, 'unknown']}
    for pid, begin, end, _attempt in rows:
        spans[owner.get(pid, 'unknown')].append((begin, end))
    print('MEASURED ' + json.dumps({
        'steps': {name: len(found) for name, found in spans.items()},
        'longest_empty_s': {name: round(longest_empty(spans[name], first, last), 1) for name in workers},
        'window_s': round((last - first).total_seconds(), 1),
        'attempts_above_1': sum(row[3] > 1 for row in rows),
        'alive': alive,
        'placement': repr(placement)[:300],
    }))
