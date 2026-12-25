# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads of the scenarios of group g (DUR-03 to DUR-06, GRF-02, LIM-02, LIM-03, QUE-01, SCH-01, SCH-02, TSK-01).

These helpers add to `harness.py`, `invariants.py` and `helpers_a.py` without changing them.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Final
from zoneinfo import ZoneInfo

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import WorkerProcess, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND
from tests import environment


def max_overlap(intervals: list[tuple[datetime, datetime]]) -> int:
    """The largest number of intervals that hold one instant. An interval that ends at an instant frees it for one
    that begins at that instant."""
    points: list[tuple[datetime, int]] = []
    for begin, end in intervals:
        points.append((begin, 1))
        points.append((end, -1))
    points.sort(key=lambda point: (point[0], point[1]))
    held = 0
    most = 0
    for _, change in points:
        held += change
        most = max(most, held)
    return most


def pids_of(worker: WorkerProcess) -> set[int]:
    """The pids of the worker process and of every process of its tree that is alive now."""
    return {worker.pid} | {p.pid for p in worker.descendants()}


async def task_run_refs[In, T, E](
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, definition: horsies.Task[In, T, E], numbers: list[int]
) -> list[horsies.TaskRunRef[In, T, E]]:
    """The task run refs that the steps `numbers` of a durable run made, as `definition` refs, in the given order."""
    refs: list[horsies.TaskRunRef[In, T, E]] = []
    for number in numbers:
        made = await inv.step_run_id(app, run, number, definition)
        assert made is not None, f'{run.id} step {number} made no run'
        refs.append(definition.ref(made))
    return refs


async def ended_steps_of_kind(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, kind: horsies.StepKind) -> int:
    """How many steps of `kind` of a workflow run have ended."""
    return sum(1 for step in await inv.steps(app, run) if isinstance(step, horsies.StepEnded) and step.kind is kind)


async def kinds_of_steps(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> dict[horsies.StepKind, int]:
    """The number of steps of each kind that a workflow run recorded."""
    counted: dict[horsies.StepKind, int] = {}
    for step in await inv.steps(app, run):
        counted[step.kind] = counted.get(step.kind, 0) + 1
    return counted


SCHEDULER_CHECK_INTERVAL: Final = timedelta(seconds=1)
"""How often the scheduler of a scenario worker looks for due fire times: below the 1 s interval of the shortest
schedule, so a fire time is made within about a second of its due time."""


def worker_app_with_scheduler(definitions: horsies.Definitions, worker: horsies.Worker) -> horsies.AsyncHorsies:
    """The async worker app of a scenario that also runs the scheduler (`Scheduler`), on the database of the scenario."""
    created = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=worker,
        scheduler=horsies.Scheduler(check_interval=SCHEDULER_CHECK_INTERVAL),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


# --- Schedules (SCH-01, SCH-02)

UTC: Final = ZoneInfo('UTC')


async def history_of(app: horsies.AsyncHorsies, name: str) -> list[horsies.Fire]:
    """The fire history of a schedule: every entry (a fired run or a refusal), oldest first."""
    entries: list[horsies.Fire] = []
    after: horsies.PageCursor | None = None
    for _ in range(inv.PAGE_BOUND):
        found = await app.schedules.fires(name, page_size=inv.PAGE_SIZE, after=after)
        assert isinstance(found, horsies.Found), (name, found)
        entries.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return sorted(entries, key=lambda entry: entry.fire_time)
    raise AssertionError(f'{name}: more than {inv.PAGE_BOUND} pages of fires')


ONLY_ID_RANGE_CLOSED: Final = frozenset({horsies.FireRefusalCode.ID_RANGE_CLOSED})
"""A fire time that the scheduler meets before the worker opens the id range of a new database is refused
`ID_RANGE_CLOSED` and stays refused."""


async def fires_of(
    app: horsies.AsyncHorsies, name: str, *, allowed: frozenset[horsies.FireRefusalCode] = ONLY_ID_RANGE_CLOSED
) -> list[horsies.FiredRun]:
    """The fires of a schedule that made a run. A refusal whose code is not in `allowed` fails the read."""
    entries = await history_of(app, name)
    for entry in entries:
        if isinstance(entry, horsies.FireRefused):
            assert entry.code in allowed, f'{name}: {entry}'
    return [entry for entry in entries if isinstance(entry, horsies.FiredRun)]


async def database_time(app: horsies.AsyncHorsies) -> datetime:
    read = await app.ops.database_time()
    assert isinstance(read, horsies.Found), read
    return read.value


async def pass_database_time(app: horsies.AsyncHorsies, span: timedelta, what: str) -> datetime:
    """Wait until the database clock has advanced by `span`; gives the time that it read at the end."""
    until = (await database_time(app)) + span

    async def read() -> datetime | None:
        now = await database_time(app)
        return now if now >= until else None

    return await wait_until(read, bound=span + STEP_BOUND, what=what)


async def wait_fires(
    app: horsies.AsyncHorsies, name: str, count: int, *, allowed: frozenset[horsies.FireRefusalCode] = ONLY_ID_RANGE_CLOSED
) -> list[horsies.FiredRun]:
    async def read() -> list[horsies.FiredRun] | None:
        fires = await fires_of(app, name, allowed=allowed)
        return fires if len(fires) >= count else None

    try:
        return await wait_until(read, bound=STEP_BOUND, what=f'{count} fires of {name}')
    except AssertionError as failure:
        state = await app.schedules.state(name)
        raise AssertionError(f'{failure}: {await fires_of(app, name)}; state {state}') from failure


def grid_points(anchor: datetime, step: timedelta, after: datetime, until: datetime) -> list[datetime]:
    """The fire times `anchor + k * step` in the open-closed window `(after, until]`."""
    first = anchor + step * (((after - anchor) // step) + 1)
    points: list[datetime] = []
    current = first
    while current <= until:
        points.append(current)
        current += step
    return points


def datetime_key(value: datetime) -> str:
    """One text for a fire time, whatever time zone its source reads it in."""
    return value.astimezone(UTC).isoformat()


async def check_catch_up[In, T, E](
    app: horsies.AsyncHorsies,
    target: horsies.DurableFunction[In, T, E] | horsies.Graph[In, T],
    fires_after: list[horsies.FiredRun],
    last_before: datetime,
    step: timedelta,
    catch_up: int,
    *,
    subject: str,
) -> None:
    """The fires that follow a pause or a downtime. The scheduler makes the newest `catch_up` due fire times of its
    check in one pass, oldest first, as consecutive fire times; the older due fire times are skipped and counted in
    `skipped_before` of the first fire. A later fire is a regular one, made a step later. `fires_after` are the fires of
    the workflow `target` with a fire time after `last_before`, oldest first."""
    assert len(fires_after) >= catch_up, f'{subject}: {len(fires_after)} fires after {last_before}, catch-up {catch_up}'
    made_at: list[datetime] = []
    for fire in fires_after:
        assert isinstance(fire.run, horsies.WorkflowRunId), fire
        state = await app.state(target.ref(fire.run))
        assert isinstance(state, horsies.Found), state
        made_at.append(state.value.started_at)
    # A regular fire can follow within milliseconds of one step, so the due time tells the two apart, not the gap.
    block = [fire for fire in fires_after if fire.fire_time <= made_at[0]]
    assert len(block) == catch_up, f'{subject}: {len(block)} fires due at the first pass, catch-up {catch_up}: {fires_after}'
    assert made_at[len(block) - 1] - made_at[0] < step / 2, f'{subject}: the catch-up fires were not made in one pass: {made_at}'
    times = [fire.fire_time for fire in block]
    assert all(later - earlier == step for earlier, later in zip(times, times[1:], strict=False)), (
        f'{subject}: the catch-up fire times {times} are not consecutive by {step}'
    )
    # The block holds the newest missed fire times: the first regular fire is one step after it.
    assert len(fires_after) > len(block), f'{subject}: no regular fire follows the catch-up block: {fires_after}'
    # guarantee: SC9
    assert fires_after[len(block)].fire_time == times[-1] + step, (
        f'{subject}: gap after catch-up block {times[-1]} -> {fires_after[len(block)].fire_time} (step {step})'
    )
    missed_before_block = (times[0] - last_before) // step - 1
    assert missed_before_block >= 1, f'{subject}: the first catch-up fire {times[0]} follows {last_before}: nothing skipped'
    # Oldest first: the first run that the catch-up makes records the skipped count, so it is the oldest fire.
    # guarantee: SC9
    assert block[0].skipped_before == missed_before_block, (
        f'{subject}: skipped_before {block[0].skipped_before}, the {missed_before_block} due fire times older than {times[0]}'
    )
    assert all(fire.skipped_before == 0 for fire in block[1:]), f'{subject}: {block}'
