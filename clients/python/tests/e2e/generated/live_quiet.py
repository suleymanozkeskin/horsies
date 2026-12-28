# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The quiet state of a live run (design 6.3): every open run waits for an outside cause and no task run is open.

A caller of a live run may send an outside event only when the case's previous window has settled. The test runtime settles
a window by stepping the engine until no step does work. A live engine has no such step, so the quiet state is read from the
public surfaces:

1. no task run is open (queued, claimed, running or waiting for a retry);
2. every open workflow run has a last history event that is a wake-up that ended `SUSPENDED`, `RE_ARMED` or `QUARANTINED_WORKFLOW_RUN`, and that wake-up began after
   the latest cause that the run can have: an accepted signal in its own history, the end of a task run that it made, the end
   of a child run that it made. A cause that came later has no wake-up yet, so the run is not yet at its wait.

The read is two sweeps that must agree: a cause that lands during the first sweep shows in the second. A read that raises a
`PerennialDefect` is data (`QuietDefect`): the run's history cannot be read, so the state is not known.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Final

import perennial
from tests.e2e.generated.palette import Palette
from tests.e2e.generated.runs import EngineFailure, RunHandle, index_runs
from tests.e2e.scenarios.invariants import PAGE_BOUND, PAGE_SIZE


@dataclass(frozen=True, slots=True)
class Quiet:
    """The quiet state: `open_runs` are the paths of the workflow runs that wait for an outside cause."""

    open_runs: frozenset[str]


@dataclass(frozen=True, slots=True)
class Busy:
    """Not quiet. `subject` names what still works or whose cause has no wake-up yet; `cause` says which."""

    subject: str
    cause: str


@dataclass(frozen=True, slots=True)
class QuietDefect:
    """A read of the quiet state raised a `PerennialDefect`: `call` and `subject` name the read, `text` is the defect."""

    call: str
    subject: str
    text: str


QuietRead = Quiet | Busy | QuietDefect | EngineFailure

WAITING_WAKE_UP_ENDS: Final[frozenset[perennial.WakeUpEndCode]] = frozenset(
    {perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.RE_ARMED, perennial.WakeUpEndCode.QUARANTINED_WORKFLOW_RUN}
)
"""The ends of a wake-up after which the run waits for a cause: `SUSPENDED` (nothing due) and `RE_ARMED` (a timer is due later,
for example the time limit of a signal wait) and `QUARANTINED_WORKFLOW_RUN` (the engine blocked the run: it waits for an outside
cancel; the ends of its own steps, which its block cancelled, wake it no more). A wake-up that ended `YIELDED` has more work now; every other end is a loss or
the end of the run, and a recovery follows."""


async def _open_task_runs(app: perennial.AsyncPerennial) -> tuple[str, ...] | EngineFailure:
    """The open task runs that a worker or a timer will move, each as its task name and state text. A task run that waits for
    its workflow run (`WAITS_FOR_WORKFLOW_RUN`, for example a retry of a step whose run the engine blocked) waits for an outside
    cause of that run: the judge reads the state of the workflow run, not of this task run."""
    found = await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=PAGE_SIZE)
    if not isinstance(found, perennial.Found):
        return EngineFailure('ops.list_runs', repr(found))
    return tuple(
        f'{item.name} {item.state}'
        for item in found.value.items
        if isinstance(item, perennial.TaskRunSummary) and not waits_for_its_workflow_run(item)
    )


def waits_for_its_workflow_run(item: perennial.TaskRunSummary) -> bool:
    return isinstance(item.state, perennial.TaskRunOpen) and item.state.code is perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN


IN_FLIGHT_CODES: Final[frozenset[perennial.TaskRunStateCode]] = frozenset(
    {perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING}
)
"""The open states of a task run whose attempt a worker holds: a kill of that worker takes the attempt."""


async def in_flight_task_runs(app: perennial.AsyncPerennial) -> int | EngineFailure:
    """How many task runs have an attempt that a worker holds now (claimed, running, or being stopped)."""
    found = await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=PAGE_SIZE)
    if not isinstance(found, perennial.Found):
        return EngineFailure('ops.list_runs', repr(found))
    return sum(
        1
        for item in found.value.items
        if isinstance(item, perennial.TaskRunSummary) and isinstance(item.state, perennial.TaskRunOpen) and item.state.code in IN_FLIGHT_CODES
    )


async def _history(app: perennial.AsyncPerennial, handle: RunHandle) -> list[tuple[datetime, object]] | QuietDefect | EngineFailure:
    ref = handle.workflow_ref
    assert ref is not None
    events: list[tuple[datetime, object]] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        try:
            found = await app.history(ref, page_size=PAGE_SIZE, after=after)
        except perennial.PerennialDefect as defect:
            return QuietDefect('app.history', handle.path, str(defect))
        if not isinstance(found, perennial.Found):
            return EngineFailure('app.history', repr(found))
        events.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return events
    return EngineFailure('app.history', f'more than {PAGE_BOUND} pages')


def _end_time_of_history(events: list[tuple[datetime, object]]) -> datetime | None:
    for at, event in events:
        if isinstance(event, perennial.WorkflowRunEndedEvent):
            return at
    return None


async def _task_end_time(app: perennial.AsyncPerennial, handle: RunHandle) -> datetime | None | QuietDefect | EngineFailure:
    """When the last attempt of a task run ended; `None` while an attempt is open or none began."""
    ref = handle.task_ref
    assert ref is not None
    try:
        found = await app.attempts(ref)
    except perennial.PerennialDefect as defect:
        return QuietDefect('app.attempts', handle.path, str(defect))
    if not isinstance(found, perennial.Found):
        return EngineFailure('app.attempts', repr(found))
    ended = [a.end.ended_at for a in found.value if isinstance(a, perennial.AttemptEnded)]
    return max(ended) if ended else None


@dataclass(frozen=True, slots=True)
class Sweep:
    """Everything one read of the quiet state looked at: the open task runs, the history of each workflow run and the end time
    of each task run's last attempt, with the maker of each run."""

    open_tasks: tuple[str, ...]
    histories: dict[str, list[tuple[datetime, object]]]  # SAFETY: a history is the list of the events of a run: each event is a class of the history of the app
    task_ends: dict[str, datetime | None]
    makers: dict[str, str | None]

    def fingerprint(self) -> tuple[object, ...]:
        """What two sweeps must share for nothing to have moved between them."""
        return (
            self.open_tasks,
            tuple((path, len(events)) for path, events in sorted(self.histories.items())),
            tuple(sorted(self.task_ends.items())),
        )


async def _sweep(app: perennial.AsyncPerennial, pal: Palette) -> Sweep | QuietDefect | EngineFailure:
    indexed = await index_runs(app, pal)
    if isinstance(indexed, EngineFailure):
        return indexed
    histories: dict[str, list[tuple[datetime, object]]] = {}  # SAFETY: a history is the list of the events of a run: each event is a class of the history of the app
    task_ends: dict[str, datetime | None] = {}
    for path, handle in sorted(indexed.items()):
        if handle.workflow_ref is not None:
            read = await _history(app, handle)
            if isinstance(read, (QuietDefect, EngineFailure)):
                return read
            histories[path] = read
        else:
            ended_at = await _task_end_time(app, handle)
            if isinstance(ended_at, (QuietDefect, EngineFailure)):
                return ended_at
            task_ends[path] = ended_at
    open_tasks = await _open_task_runs(app)
    if isinstance(open_tasks, EngineFailure):
        return open_tasks
    return Sweep(open_tasks, histories, task_ends, {path: handle.maker for path, handle in indexed.items()})


def judge_sweep(sweep: Sweep) -> Quiet | Busy:
    """The quiet state of one sweep, or what is not quiet in it."""
    if sweep.open_tasks:
        return Busy('task runs', '; '.join(sweep.open_tasks))
    ends = {path: _end_time_of_history(events) for path, events in sweep.histories.items()}
    causes: dict[str, list[datetime]] = {path: [] for path in sweep.histories}
    for path, events in sweep.histories.items():
        causes[path].extend(at for at, event in events if isinstance(event, perennial.SignalAcceptedEvent))
    for path, maker in sweep.makers.items():
        ended_at = sweep.task_ends[path] if path in sweep.task_ends else ends[path]
        if maker is not None and maker in causes and ended_at is not None:
            causes[maker].append(ended_at)
    waiting: set[str] = set()
    for path, events in sorted(sweep.histories.items()):
        if ends[path] is not None:
            continue
        last = events[-1][1]
        if not isinstance(last, perennial.WakeUpEndedEvent):
            return Busy(path, 'the last history event is not a wake-up end')
        if last.ended_how not in WAITING_WAKE_UP_ENDS:
            return Busy(path, f'the last wake-up ended {last.ended_how.name}')
        if last.ended_how is perennial.WakeUpEndCode.QUARANTINED_WORKFLOW_RUN:
            waiting.add(path)  # a blocked run takes no wake-up for the end of a step or a child: only an outside cancel ends it
            continue
        if causes[path] and last.began_at <= max(causes[path]):
            return Busy(path, 'a cause came after the last wake-up began')
        waiting.add(path)
    return Quiet(frozenset(waiting))


async def read_quiet(app: perennial.AsyncPerennial, pal: Palette) -> QuietRead:
    """One read of the quiet state: two sweeps over the public surfaces, which must agree. A wake-up that is in flight has a
    cause with a time after the last wake-up end (so the first sweep finds it busy); a cause that lands during a sweep makes
    the second sweep differ from the first. Changes nothing."""
    first = await _sweep(app, pal)
    if isinstance(first, (QuietDefect, EngineFailure)):
        return first
    judged = judge_sweep(first)
    if isinstance(judged, Busy):
        return judged
    second = await _sweep(app, pal)
    if isinstance(second, (QuietDefect, EngineFailure)):
        return second
    if first.fingerprint() != second.fingerprint():
        return Busy('runs', 'the state changed between two reads')
    return judged
