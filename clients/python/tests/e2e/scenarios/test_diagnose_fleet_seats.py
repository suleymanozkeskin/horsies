"""DIAGNOSTIC, never landed: the fleet of FLT-10 with no kill. How long does a healthy worker hold no step while steps wait?"""

from __future__ import annotations

import asyncio
import json
import time
import pytest

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id
from tests.e2e.scenarios.programs import fleet_churn as fc
from tests.e2e.scenarios.test_flt_10_fleet_churn import LABELS, LOCATORS

BOUND_S = 300.0


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_places_of_the_queue_and_steps_of_each_worker_after_two_kills(scenario: Scenario) -> None:
    """Every half second: how many steps hold a place of the queue, how many never started, and which workers run one."""
    prog, url = fc.program(), scenario.url
    kinds = {'mixed1': 'mixed', 'mixed2': 'mixed', 'isolated': 'isolated', 'shared': 'shared'}
    workers = {name: scenario.workers.start(LOCATORS[kind], name=name) for name, kind in kinds.items()}
    samples: list[dict[str, object]] = []
    kills: list[dict[str, object]] = []
    async with open_app(prog.definitions, url) as app:
        for worker in workers.values():
            await live_worker_id(app, worker.pid)
        for label in LABELS:
            started = await when_range_open(lambda label=label: app.start(prog.churn, fc.ChurnIn(label=label)))
            assert isinstance(started, perennial.Started), started
        begin = time.monotonic()
        live_since = {name: begin for name in workers}
        while True:
            at = time.monotonic()
            running = await app.ops.list_runs(
                perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.RUNNING})), page_size=100,
            )
            assert isinstance(running, perennial.Found), running
            applied = {effect.key for effect in ledger.effects(url) if effect.effect == 'step'}
            starts = ledger.body_starts(url, 'step')
            newest = {start.key: start for start in starts}
            bodies = [start.pid for key, start in newest.items() if key not in applied]
            pids = {name: {worker.pid} | {child.pid for child in worker.descendants()} for name, worker in workers.items()}
            samples.append({
                't': round(at - begin, 2), 'places': len(running.value.items), 'never_started': fc.TOTAL_STEPS - len(newest),
                'on': {name: sum(pid in pids[name] for pid in bodies) for name in workers},
            })
            # The kills of rounds 1 and 2, at the times at which the green runs have them.
            for after, victim in ((10.0, 'mixed1'), (40.0, 'mixed2')):
                if at - begin >= after and victim in workers:
                    workers.pop(victim).kill_tree()
                    replacement = scenario.workers.start(LOCATORS['mixed'], name=f'{victim}r')
                    await live_worker_id(app, replacement.pid)
                    workers[f'{victim}r'] = replacement
                    live_since[f'{victim}r'] = time.monotonic()
                    kills.append({'victim': victim, 't': round(at - begin, 2), 'replacement_live': round(time.monotonic() - begin, 2)})
            if len(applied) >= fc.TOTAL_STEPS:
                break
            assert at - begin < BOUND_S, f'{len(applied)} steps in {BOUND_S} s'
            await asyncio.sleep(0.5)
        alive = {name: worker.alive() for name, worker in workers.items()}
        placement = await app.tasks.state(fc.STEP_TASK_NAME)
    waiting = [sample for sample in samples if sample['never_started']]
    full_from = next(number for number, sample in enumerate(waiting) if sample['places'] == fc.STEP_QUEUE_CAP)

    def longest(holds: list[tuple[float, bool]]) -> float:
        """The longest time between the first and the last of consecutive samples with the fact."""
        best, since = 0.0, None
        for when, fact in holds:
            since = (when if since is None else since) if fact else None
            best = max(best, when - since if since is not None else 0.0)
        return round(best, 1)

    print('MEASURED ' + json.dumps({
        'cap': fc.STEP_QUEUE_CAP,
        'longest_free_place_s': longest([(s['t'], s['places'] < fc.STEP_QUEUE_CAP) for s in waiting[full_from:]]),
        'samples_by_places': {str(n): sum(s['places'] == n for s in waiting[full_from:]) for n in range(fc.STEP_QUEUE_CAP + 1)},
        'longest_empty_s': {
            name: longest([(s['t'], s['on'][name] == 0) for s in waiting if name in s['on'] and s['t'] >= live_since[name] - begin])
            for name in live_since
        },
        'kills': kills, 'alive': alive, 'placement': repr(placement)[:200], 'steps_waited_until_s': waiting[-1]['t'],
    }))
