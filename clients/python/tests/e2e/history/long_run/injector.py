"""The fault injector of a long run: one fault at a time, a seeded pause between two faults.

Each fault is written once it ended: `FaultFired` with the proof that it acted (an exit code, a count of reset or held
connections, the marker of a dropped answer), or `FaultNotFired` with what it did not find. A fault that did not fire
counts in no allowance of the checker.
"""

from __future__ import annotations

import asyncio
import os
import random
import signal
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import psutil
import psycopg

from faults.tier1.harness.statement_reply_reset import StatementReplyResetProxy
from tests.e2e.history.form import CallerApp, FaultFired, FaultKind, FaultNotFired, Source
from tests.e2e.history.long_run import bounds
from tests.e2e.history.long_run.fleet import Fleet, Slot
from tests.e2e.history.long_run.recorder import HistoryWriter, now_ns

FAULT_WEIGHTS: Final[tuple[tuple[FaultKind, int], ...]] = (
    (FaultKind.KILL_WORKER, 20), (FaultKind.KILL_CHILD, 15), (FaultKind.CUT_WORKER, 20), (FaultKind.HOLD_WORKER, 15),
    (FaultKind.LOSE_WORKER_REPLY, 15), (FaultKind.LOSE_CALLER_REPLY, 15),
)
"""Each fault kind and its weight. Engine tuning: the weights set how often each kind is in the history."""

NOT_FIRED_CAUSES: Final[dict[FaultKind, str]] = {
    FaultKind.KILL_WORKER: 'the slot had no live worker',
    FaultKind.KILL_CHILD: 'no child of the worker held a started body',
    FaultKind.CUT_WORKER: 'the worker had no open connection',
    FaultKind.HOLD_WORKER: 'the worker had no open connection',
    FaultKind.LOSE_WORKER_REPLY: 'no committed answer to a begin or an end of attempts inside the wait',
    FaultKind.LOSE_CALLER_REPLY: 'no committed answer to a send, a start or a signal inside the wait',
}
"""What a fault of each kind did not find when it did not fire."""

LOST_REPLY_WAIT: Final = timedelta(seconds=10)
"""How long an armed proxy waits for a committed answer to drop. Engine tuning: a shorter wait leaves more drops not
fired when the calls are few; a drop that did not fire is recorded so and counts in no allowance."""

CHILD_GONE_WAIT: Final = timedelta(seconds=5)
"""How long the injector waits for a killed child process to leave the process table (or to be a zombie)."""

POLL_S: Final = 0.05
"""The pause between two reads of a proxy count or of a process. Engine tuning: it sets how soon a fault is seen."""

ACTIVE_PIDS_SQL: Final = (
    'SELECT DISTINCT s.pid FROM e2e_body_starts s'
    ' WHERE NOT EXISTS (SELECT 1 FROM e2e_effects e WHERE e.effect = s.body AND e.key = s.key)'
)
"""The processes whose bodies started and applied no effect yet: the children that hold a body."""


def _active_pids(direct_url: str) -> set[int]:
    with psycopg.connect(direct_url, autocommit=True) as connection:
        return {int(row[0]) for row in connection.execute(ACTIVE_PIDS_SQL).fetchall()}


def _children(pid: int) -> set[int]:
    try:
        return {child.pid for child in psutil.Process(pid).children(recursive=True)}
    except psutil.NoSuchProcess:
        return set()


@dataclass(frozen=True, slots=True)
class Left:
    """The process is not in the process table any more."""

    cause: str


@dataclass(frozen=True, slots=True)
class Present:
    """The process is in the process table; `status` is its state (a zombie has ended and waits for its parent)."""

    status: str


def _process_of(pid: int) -> Left | Present:
    try:
        return Present(psutil.Process(pid).status())
    except psutil.NoSuchProcess as error:
        return Left(str(error))


def _signal_kill(pid: int) -> Left | None:
    """SIGKILL to `pid`; a `Left` when the process had ended before the signal, None when the signal was sent."""
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError as error:
        return Left(str(error))
    return None


async def _kill_child(slot: Slot, direct_url: str) -> str | None:
    """Kills one child of the worker of `slot` that holds a started body; gives the proof, or None when none holds one
    or the chosen child ended before the signal."""
    if slot.live is None:
        return None
    children = await asyncio.to_thread(_children, slot.live.process.pid)
    holding = sorted(children & await asyncio.to_thread(_active_pids, direct_url))
    if not holding or _signal_kill(holding[0]) is not None:
        return None
    pid = holding[0]
    for _ in range(int(CHILD_GONE_WAIT.total_seconds() / POLL_S)):
        match _process_of(pid):
            case Left() | Present(status=psutil.STATUS_ZOMBIE):
                return f'child pid {pid} of {slot.live.process.name} killed while it held a started body'
            case Present():
                await asyncio.sleep(POLL_S)
    raise AssertionError(f'child pid {pid}: still runs {CHILD_GONE_WAIT} after SIGKILL')


async def _lose_reply(proxy: StatementReplyResetProxy) -> str | None:
    """Arms `proxy` for one drop; gives the proof, or None when no committed answer came inside the wait."""
    before = proxy.reset_count
    proxy.arm(1)
    for _ in range(int(LOST_REPLY_WAIT.total_seconds() / POLL_S)):
        if proxy.reset_count > before:
            marker = proxy.fired_markers[-1].decode('ascii')
            return f'dropped the committed answer of a statement with {marker!r}; lost rows so far {proxy.lost_rows}'
        await asyncio.sleep(POLL_S)
    proxy.disarm()
    return None


async def _hold(slot: Slot, rng: random.Random) -> str | None:
    held = timedelta(seconds=rng.uniform(bounds.HOLD_LOW.total_seconds(), bounds.HOLD_HIGH.total_seconds()))
    links = slot.proxy.hold(held)
    if links == 0:
        slot.proxy.release()
        return None
    await asyncio.sleep(held.total_seconds())
    return f'held {links} connections of {slot.name} for {held.total_seconds():.2f} s'


async def act(
    kind: FaultKind, slot: Slot, fault_id: int, fleet: Fleet, caller_proxy: StatementReplyResetProxy,
    direct_url: str, rng: random.Random,
) -> str | None:
    """Does one fault; gives its proof, or None when it found nothing to act on. `caller_proxy` is the proxy of the
    caller app that `inject` chose."""
    match kind:
        case FaultKind.KILL_WORKER:
            code = await fleet.kill(slot, fault_id)
            return None if code is None else f'{slot.name} killed with exit code {code}'
        case FaultKind.KILL_CHILD:
            return await _kill_child(slot, direct_url)
        case FaultKind.CUT_WORKER:
            links = slot.proxy.cut_all()
            return None if links == 0 else f'reset {links} connections of {slot.name}'
        case FaultKind.HOLD_WORKER:
            return await _hold(slot, rng)
        case FaultKind.LOSE_WORKER_REPLY:
            return await _lose_reply(slot.proxy)
        case FaultKind.LOSE_CALLER_REPLY:
            return await _lose_reply(caller_proxy)


async def inject(
    fleet: Fleet, caller_proxies: dict[CallerApp, StatementReplyResetProxy], writer: HistoryWriter, direct_url: str,
    seed: int, kinds: frozenset[FaultKind], stop_at_ns: int,
) -> int:
    """Faults until the faulted phase ends; gives the number of faults that fired. A dropped reply of the callers goes
    to the proxy of one caller app, chosen by the seed: of the repairing app (the call repairs it) or of the surfacing
    app (the call answers an unknown outcome)."""
    rng = random.Random(f'{seed}-faults')
    weighted = [(kind, weight) for kind, weight in FAULT_WEIGHTS if kind in kinds]
    fired, fault_id = 0, 0
    while True:
        await asyncio.sleep(rng.uniform(bounds.FAULT_PAUSE_LOW.total_seconds(), bounds.FAULT_PAUSE_HIGH.total_seconds()))
        if now_ns() >= stop_at_ns:
            return fired
        fault_id += 1
        kind = rng.choices([item for item, _ in weighted], weights=[weight for _, weight in weighted])[0]
        slot = rng.choice(fleet.slots)
        app_kind = rng.choice(sorted(caller_proxies, key=lambda kind: kind.value))
        target = f'callers of the {app_kind.value} app' if kind is FaultKind.LOSE_CALLER_REPLY else slot.name
        started = now_ns()
        proof = await act(kind, slot, fault_id, fleet, caller_proxies[app_kind], direct_url, rng)
        if proof is None:
            writer.setting(Source.LONG_RUN_FAULTS, FaultNotFired(fault_id, kind, target, started, NOT_FIRED_CAUSES[kind]))
        else:
            fired += 1
            writer.setting(Source.LONG_RUN_FAULTS, FaultFired(fault_id, kind, target, started, now_ns(), proof))
