# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads and waits of the scenarios DUR-01, DUR-02, CMP-03 and SIG-01.

These helpers add to `harness.py` and `invariants.py` without changing them: they live in a module of their own so that
the scenario groups that other agents write do not meet in one file.
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any, Final, overload

import perennial

import perennial.sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import POLL, WORKER_BOOT_BOUND, open_app, wait_until
from tests.e2e.scenarios.programs.common import DEATH_SPAN

REAPER_PASS_INTERVAL: Final = timedelta(seconds=30)
"""The default check_interval of a worker's recovery pass: a dead worker is declared at a pass, two reads of its beat
count `DEATH_SPAN` apart (bug B23: up to two passes after the kill until p4/worker-stopped-state lands)."""

RECOVERY_BOUND: Final = DEATH_SPAN + 3 * REAPER_PASS_INTERVAL + timedelta(seconds=30)
"""From a kill to the next state of a recovered run: the death span, three reaper passes (the new worker's first pass
can fall before the death span ends, and the wake-up recovery runs at a later pass), and the boot of the worker."""

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a gated step, a node or a wait may take to show its state on a loaded machine."""


async def live_worker_id(app: perennial.AsyncPerennial, pid: int) -> perennial.WorkerId:
    """The worker id of the live worker process `pid`, once `ops.health()` lists it."""

    async def read() -> perennial.WorkerId | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        for facts in health.value.workers:
            if isinstance(facts, perennial.WorkerFacts) and facts.pid == pid and facts.state is perennial.WorkerStateCode.LIVE:
                return facts.id
        return None

    return await wait_until(read, bound=WORKER_BOOT_BOUND, what=f'the worker of pid {pid} live in ops.health()')


async def worker_facts(
    app: perennial.AsyncPerennial, worker: perennial.WorkerId
) -> perennial.WorkerFacts | perennial.WorkerWithoutSnapshot:
    """What `ops.health()` reads of `worker`; a worker that it does not list fails."""
    health = await app.ops.health()
    assert isinstance(health, perennial.Found), health
    found = [facts for facts in health.value.workers if facts.id == worker]
    assert len(found) == 1, f'ops.health lists {worker} {len(found)} times: {health.value.workers}'
    return found[0]


async def worker_state(app: perennial.AsyncPerennial, worker: perennial.WorkerId) -> perennial.WorkerStateCode:
    """The state that `ops.health()` gives `worker`."""
    return (await worker_facts(app, worker)).state


async def state_at_next_beat(
    app: perennial.AsyncPerennial, worker: perennial.WorkerId, last_beat: datetime
) -> perennial.WorkerStateCode:
    """The state of `worker` once it beat after `last_beat`, or once it is no longer LIVE."""

    async def read() -> perennial.WorkerStateCode | None:
        facts = await worker_facts(app, worker)
        beat_or_ended = facts.last_beat_at > last_beat or facts.state is not perennial.WorkerStateCode.LIVE
        return facts.state if beat_or_ended else None

    return await wait_until(read, bound=STEP_BOUND, what=f'a beat of worker {worker} after {last_beat}')


async def task_status_within(
    app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef, code: perennial.TaskRunStateCode, *, bound: timedelta
) -> perennial.TaskRunState:
    """The status of `run` once it is open with `code`; a run that is not so when `bound` ends gives the status that it
    has then, for the assertion of the caller."""
    deadline = time.monotonic() + bound.total_seconds()
    while True:
        found = await app.state(run)
        assert isinstance(found, perennial.Found), f'state of {run.id}: {found}'
        status = found.value.state
        if (isinstance(status, perennial.TaskRunOpen) and status.code is code) or time.monotonic() >= deadline:
            return status
        await asyncio.sleep(POLL.total_seconds())


async def open_step_of_kind(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind) -> bool:
    """The run has a step of `kind` that has not ended."""
    return any(isinstance(s, perennial.StepOpen) and s.kind is kind for s in await inv.steps(app, run))


async def wait_for_open_step(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind, *, what: str) -> None:
    async def read() -> bool | None:
        return True if await open_step_of_kind(app, run, kind) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


WAITING_WAKE_UP_ENDS: Final = frozenset({perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.RE_ARMED})
"""The ends of a wake-up whose run waits: for an event only, or also for a time."""


async def last_wake_up_suspended(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> bool:
    """The last wake-up of the run left it waiting and no live worker runs a wake-up now: the run holds no seat."""
    wake_ups = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
    return (
        bool(wake_ups)
        and wake_ups[-1].ended_how in WAITING_WAKE_UP_ENDS
        and await inv.open_wake_up_count(app) == 0
    )


async def suspended_in_step_of_kind(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind) -> bool:
    """The run waits in an open step of `kind` and holds no seat."""
    return await open_step_of_kind(app, run, kind) and await last_wake_up_suspended(app, run)


async def step_record_times(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind
) -> list[tuple[datetime, perennial.StepStateCode]]:
    """The times and states of every record of the steps of `kind` of a run, in order."""
    return [
        (at, event.state)
        for at, event in await inv.history(app, run)
        if isinstance(event, perennial.StepRecordedEvent) and event.kind is kind
    ]


async def step_numbers_of_kind(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind) -> list[int]:
    """The numbers of the steps of `kind` of a run, in order."""
    return [s.number for s in await inv.steps(app, run) if s.kind is kind]


async def check_attempts_match_ledger(
    app: perennial.AsyncPerennial, url: str, runs: dict[tuple[str, str], Any], effect_of_body: dict[str, str] | None = None  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
) -> None:
    """history_matches_effects, for task steps: for each `(body, key)` the attempts that `app.attempts` reads are as
    many as the body starts of the ledger, and the completed attempts are as many as the effects of the body (the effect
    has the name of the body unless `effect_of_body` names another)."""
    effects = {(e.effect, e.key): e for e in ledger.effects(url)}
    all_starts = ledger.body_starts(url)
    starts = Counter((s.body, s.key) for s in all_starts)
    for (body, key), run in runs.items():
        facts = await inv.attempts(app, run)
        inv.check_attempt_sequence(facts, subject=f'{body} {key}')
        starts_here = [s for s in all_starts if s.body == body and s.key == key]
        inv.check_attempt_starts(starts_here, facts, subject=f'{body} {key}')
        assert len(facts) == starts[(body, key)], f'{body} {key}: {len(facts)} attempts, {starts[(body, key)]} body starts'
        completed_attempts = [
            a for a in facts if isinstance(a, perennial.AttemptEnded) and isinstance(a.end, perennial.AttemptCompleted)
        ]
        effect = effects.get(((effect_of_body or {}).get(body, body), key))
        applied = 1 if effect is not None else 0
        assert len(completed_attempts) == applied, (
            f'{body} {key}: {len(completed_attempts)} completed attempts, {applied} effects applied'
        )
        if effect is not None:
            assert [a.number for a in completed_attempts] == [effect.attempt], (
                f'{body} {key}: completed attempts {[a.number for a in completed_attempts]}, '
                f'but the effect was applied by attempt {effect.attempt}'
            )


async def check_fresh_app_reads(definitions: perennial.Definitions, url: str, outcomes: Sequence[tuple[Any, object]]) -> None:
    """outcome_everywhere, last surface: an app made after the end reads the same outcome of every run."""
    async with open_app(definitions, url) as fresh:
        for run, outcome in outcomes:
            read = await fresh.wait(run, max_wait=timedelta(0))
            assert read == outcome, f'{run.id}: a fresh app read {read}, expected {outcome}'


@overload
async def wait_for_end[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.TaskRunRef[In, T, E], *, bound: timedelta
) -> perennial.sets.TaskWaitOutcome[T, E]: ...


@overload
async def wait_for_end[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.DurableRunRef[In, T, E], *, bound: timedelta
) -> perennial.sets.DurableWaitOutcome[T, E]: ...


@overload
async def wait_for_end[In, T](
    app: perennial.AsyncPerennial, run: perennial.GraphRunRef[In, T], *, bound: timedelta
) -> perennial.sets.GraphWaitOutcome[T]: ...


async def wait_for_end(
    app: perennial.AsyncPerennial, run: perennial.AnyRunRef, *, bound: timedelta
) -> perennial.sets.TaskWaitOutcome[object, object] | perennial.sets.DurableWaitOutcome[object, object] | perennial.sets.GraphWaitOutcome[object]:
    """`app.wait` of a run that must end within `bound`; a run that stays open fails with its state, its quarantine
    (reason and detail) and the kinds of its history events, so a failed scenario names its cause."""
    outcome = await app.wait(run, max_wait=bound)
    if not isinstance(outcome, perennial.StillOpen):
        return outcome
    state = await app.state(run)
    kinds = (
        [type(event).__name__ for _, event in await inv.history(app, run)]
        if isinstance(run, (perennial.DurableRunRef, perennial.GraphRunRef))
        else []
    )
    raise AssertionError(f'run {run.id} did not end within {bound}: {outcome}; state {state}; history {kinds}')


async def describe_run(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> str:
    """The state, the steps and the history event kinds of a workflow run, for the message of a failed wait."""
    state = await app.state(run)
    steps = [str(s) + f' #{s.number} {s.kind.value}' for s in await inv.steps(app, run)]
    kinds = [type(event).__name__ for _, event in await inv.history(app, run)]
    return f'state {state}; steps {steps}; history {kinds}'
