"""Runs the cases of how a body ends against live workers, beside each other, and gives what each case did."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import signal
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Final, assert_never

import psutil

import horsies
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e import body_ends_programs as programs
from tests.e2e.body_ends_cases import Case, ChildAfter, Stop, Then
from tests.e2e.body_ends_lines import (
    Body,
    Gone,
    LivesOn,
    ProcessLife,
    SideBySide,
    bodies_of,
    lines_of,
    side_by_side_in_a_process,
    side_by_side_in_a_run,
)
from tests.e2e.body_ends_programs import Crew, DurableRun, StepOfARun, TaskRun, Work
from tests.e2e.scenarios.harness import (
    IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
    WorkerProcess,
    Workers,
    open_app,
    serving_worker_id,
    when_range_open,
)
from tests.e2e.scenarios.invariants import events_of, history, steps, task_run_id_of_step

RUN_ENDS_WITHIN: Final[timedelta] = timedelta(seconds=60)
"""How long a run of a case may take on a loaded machine. The longest one needs about 15 s: the time limit of a wake-up, its
cancel grace of 5 s, a new child, and the next wake-up."""
BODY_STARTS_WITHIN: Final[float] = 30.0
CHILD_ENDS_WITHIN: Final[float] = 30.0
"""Seconds. Above the drain time that the workers of the suite give a child that is replaced."""
CHILD_SERVES_ON_FOR: Final[float] = 2.0
"""Seconds after the last body of a case in which a child that stays is still there. A child that is replaced ends at once
when it holds no other run."""
BETWEEN_TWO_LOOKS: Final[float] = 0.05
BETWEEN_TWO_FOLLOWERS: Final[float] = 0.3
"""Seconds. Engine tuning: more followers find a seat that is free too early sooner, and take more seats from the cases."""


# --- the life of the processes


def _lives(pid: int) -> bool:
    try:
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:  # kein-slop: ignore[no-swallowed-failure] -- the error is the answer: there is no such process
        return False


@dataclass
class ProcessWatch:
    """Looks all the time at each process that wrote a line into the folder."""

    folder: Path
    _last_seen: dict[int, float] = field(default_factory=dict[int, float])
    _gone: set[int] = field(default_factory=set[int])

    def bodies(self) -> list[Body]:
        """The bodies of all files of the folder, in the order of their starts."""
        return bodies_of(line for path in sorted(self.folder.glob('*.lines')) for line in lines_of(path))

    def look(self) -> None:
        for body in self.bodies():
            if body.pid in self._gone:
                continue
            # The time comes first: the process lived at this time or later.
            now = time.time()
            if _lives(body.pid):
                self._last_seen[body.pid] = now
            else:
                self._last_seen.setdefault(body.pid, body.last_line_at)
                self._gone.add(body.pid)

    def lives(self) -> Mapping[int, ProcessLife]:
        return {pid: Gone(seen) if pid in self._gone else LivesOn() for pid, seen in self._last_seen.items()}

    @contextlib.asynccontextmanager
    async def looking(self) -> AsyncGenerator[None]:
        async def look_again() -> None:
            while True:
                self.look()
                await asyncio.sleep(BETWEEN_TWO_LOOKS)

        looks = asyncio.create_task(look_again())
        try:
            yield
        finally:
            looks.cancel()
            await asyncio.gather(looks, return_exceptions=True)
            self.look()


# --- what a case did


@dataclass(frozen=True)
class Sight:
    """What the suite saw of a case. `first_end`: the code of the first attempt, or the end of the first wake-up. `end`: the
    end of the run. `child`: what became of the child of the first body."""

    first_end: str
    end: str
    child: ChildAfter


@dataclass(frozen=True)
class NotSeen:
    """The case did not run to its end."""

    why: str


@dataclass(frozen=True)
class Shown:
    """The sights of all cases, and what the bodies of all workers wrote."""

    sights: Mapping[str, Sight | NotSeen]
    bodies: Sequence[Body]
    in_one_run: Sequence[SideBySide]
    on_one_seat: Sequence[SideBySide]
    crews: Mapping[Crew, str]
    """The problems of each worker outside the cases, or an empty text."""

    def bodies_of(self, case: Case) -> list[Body]:
        return [body for body in self.bodies if body.run == case.id]

    def side_by_side_in(self, case: Case) -> list[SideBySide]:
        return [pair for pair in self.in_one_run if pair.later.run == case.id]


def _end_of_attempt(attempt: object) -> str:  # SAFETY: the attempt facts are a closed union; this function names each member that a run which ended can have
    assert isinstance(attempt, horsies.AttemptEnded), f'the first attempt did not end: {attempt}'
    match attempt.end:
        case horsies.AttemptCompleted():
            return 'COMPLETED'
        case horsies.AttemptCancelled():
            return 'CANCELLED'
        case horsies.AttemptEndedByHorsies(code=code):
            return code.value
        case horsies.AttemptFailed() as failed:
            return str(failed)
        case _:
            assert_never(attempt.end)


def _end_of_run(outcome: object) -> str:  # SAFETY: a wait answers one closed union for each form of a run; this function names the ends that a case can have
    match outcome:
        case horsies.Completed():
            return 'COMPLETED'
        case horsies.NotCompleted(horsies.Cancelled()):
            return 'CANCELLED'
        case _:
            return str(outcome)


@dataclass
class CrewRun:
    """One worker of the suite with its database, while it runs its cases."""

    crew: Crew
    app: horsies.AsyncHorsies
    worker: WorkerProcess
    watch: ProcessWatch

    def _bodies(self, case: Case) -> list[Body]:
        return [body for body in self.watch.bodies() if body.run == case.id]

    async def _until(self, holds: Callable[[], bool], *, seconds: float, what: str) -> None:
        until = time.monotonic() + seconds
        while not holds():
            assert time.monotonic() < until, f'not within {seconds} s: {what}'
            await asyncio.sleep(BETWEEN_TWO_LOOKS)

    async def show(self, case: Case) -> Sight | NotSeen:
        """Runs `case`. A failure is an answer: it must not hide the other cases."""
        try:
            return await self._run(case)
        except (AssertionError, horsies.HorsiesDefect) as failed:  # kein-slop: ignore[no-swallowed-failure] -- the answer carries the text of the failure, and the test of this case fails with it
            return NotSeen(f'{type(failed).__name__}: {failed}')

    async def _run(self, case: Case) -> Sight:
        work = Work(case=case.id, run=case.id, does=case.does, path=str(self.watch.folder / f'{case.id}.lines'))
        program = programs.program_of(case)
        match program:
            case None:
                raise AssertionError('this client has no program for the case')
            case TaskRun(task=task):
                sent = await when_range_open(lambda: self.app.send(task, work))
                assert isinstance(sent, horsies.Sent), sent
                await self._stop(case, sent.run)
                end = _end_of_run(await self.app.wait(sent.run, max_wait=RUN_ENDS_WITHIN))
                first_end = await self._first_attempt(sent.run)
            case StepOfARun(function=function):
                run = await self._started(function, work)
                end = _end_of_run(await self.app.wait(run, max_wait=RUN_ENDS_WITHIN))
                step = next(iter(await steps(self.app, run)))
                first_end = await self._first_attempt(horsies.TaskRunRef.of_id(task_run_id_of_step(step)))
            case DurableRun(function=function):
                run = await self._started(function, work)
                end = _end_of_run(await self.app.wait(run, max_wait=RUN_ENDS_WITHIN))
                first_end = end if case.stop is Stop.NOTHING else await self._first_wake_up(run)
            case _:
                assert_never(program)
        assert self._bodies(case), f'no body of the case wrote a line, and the run ended {end}'
        return Sight(first_end=first_end, end=end, child=await self._child_after(case))

    async def _started(self, function: programs.DurableProgram, work: Work) -> horsies.DurableRunRef[Work, int, None]:
        started = await when_range_open(lambda: self.app.start(function, work))
        assert isinstance(started, horsies.Started), started
        return started.run

    async def _stop(self, case: Case, run: horsies.AnyTaskRunRef) -> None:
        """Asks the first body to stop, when the case does it from outside."""
        match case.stop:
            case Stop.NOTHING | Stop.TIMEOUT | Stop.SUSPEND | Stop.WAKE_UP_TIME_LIMIT:
                return
            case Stop.OPERATOR_CANCEL:
                await self._until(lambda: bool(self._bodies(case)), seconds=BODY_STARTS_WITHIN, what='the first body runs')
                cancelled = await self.app.cancel(run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='the case stops it')
                assert isinstance(cancelled, horsies.Applied), cancelled
            case Stop.WORKER_DRAIN:
                await self._until(lambda: bool(self._bodies(case)), seconds=BODY_STARTS_WITHIN, what='the first body runs')
                self.worker.process.send_signal(signal.SIGTERM)
            case _:
                assert_never(case.stop)

    async def _first_attempt(self, run: horsies.AnyTaskRunRef) -> str:
        found = await self.app.attempts(run)
        assert isinstance(found, horsies.Found), found
        first = next((attempt for attempt in found.value if attempt.number == 1), None)
        assert first is not None, f'no record of the first attempt: {found.value}'
        return _end_of_attempt(first)

    async def _first_wake_up(self, run: horsies.AnyWorkflowRunRef) -> str:
        return events_of(await history(self.app, run), horsies.WakeUpEndedEvent)[0].ended_how.value

    async def _child_after(self, case: Case) -> ChildAfter:
        """What became of the child of the first body. It is read when no body of the case runs any more. A child stays when it
        lives for a while after that, or when it ran something else since then."""

        def over(body: Body) -> bool:
            return body.wrote_its_end or not _lives(body.pid)

        await self._until(
            lambda: all(map(over, self._bodies(case))),
            seconds=CHILD_ENDS_WITHIN,
            what='each body of the case wrote its end or lost its process',
        )
        first = self._bodies(case)[0]
        if case.stop is Stop.WORKER_DRAIN:
            # The child ends with its worker. It stayed when the body reached its end in it.
            return ChildAfter.STAYS if first.wrote_its_end else ChildAfter.REPLACED
        until = time.monotonic() + (CHILD_SERVES_ON_FOR if case.child is ChildAfter.STAYS else CHILD_ENDS_WITHIN)
        while time.monotonic() < until:
            if not _lives(first.pid):
                ran_more = any(
                    body.pid == first.pid and body.run != first.run and body.started_at > first.last_line_at
                    for body in self.watch.bodies()
                )
                return ChildAfter.STAYS if ran_more else ChildAfter.REPLACED
            await asyncio.sleep(BETWEEN_TWO_LOOKS)
        return ChildAfter.STAYS

    @contextlib.asynccontextmanager
    async def followed(self) -> AsyncGenerator[None]:
        """Sends short runs for each kind of seat, all the time."""
        path = str(self.watch.folder / 'followers.lines')

        def follower(kind: str, number: int) -> Work:
            return Work(case='follower', run=f'{kind}-follower-{number}', does=programs.Does.RETURNS, path=path)

        async def send_followers() -> None:
            for number in itertools.count(1):
                await _sent(self.app.send(programs.follower, follower('async', number)))
                await _sent(self.app.send(programs.thread_follower, follower('thread', number)))
                await _sent(self.app.send(programs.isolated_follower, follower('isolated', number)))
                await asyncio.sleep(BETWEEN_TWO_FOLLOWERS)

        followers = asyncio.create_task(send_followers())
        try:
            yield
        finally:
            followers.cancel()
            await asyncio.gather(followers, return_exceptions=True)

    async def has_a_child_for_each_seat(self) -> str:
        """An empty text when the worker has as many child processes as its settings say, else the difference."""
        wanted = programs.children_of(self.crew).count
        until = time.monotonic() + CHILD_ENDS_WITHIN
        found = len(self.worker.descendants())
        while found < wanted and time.monotonic() < until:
            await asyncio.sleep(BETWEEN_TWO_LOOKS)
            found = len(self.worker.descendants())
        return '' if found >= wanted else f'the worker has {found} child processes, not {wanted}'


async def _sent[R](outcome: Awaitable[horsies.SendOutcome[R]]) -> None:
    sent = await outcome
    assert isinstance(sent, horsies.Sent), sent


# --- the order of the cases


async def _show_beside_each_other(run: CrewRun, cases: Sequence[Case]) -> dict[str, Sight | NotSeen]:
    sights = await asyncio.gather(*(run.show(case) for case in cases))
    return {case.id: sight for case, sight in zip(cases, sights, strict=True)}


async def _show_main(run: CrewRun, cases: Sequence[Case]) -> dict[str, Sight | NotSeen]:
    """The case that needs a child which ran nothing before comes first. The cases with a second body come next, while seats are
    free for it: a body that starts too early then finds one. The others come last."""
    fresh = [case for case in cases if programs.needs_a_fresh_child(case)]
    with_a_second_body = [case for case in cases if case not in fresh and case.then is not Then.NOTHING]
    others = [case for case in cases if case not in fresh and case not in with_a_second_body]
    sights = await _show_beside_each_other(run, fresh)
    async with run.followed():
        sights |= await _show_beside_each_other(run, with_a_second_body)
        sights |= await _show_beside_each_other(run, others)
    return sights


async def _show_crew(crew: Crew, cases: Sequence[Case], folder: Path) -> Shown:
    admin_url, name, url = create_temp_database(idle_in_transaction_timeout=IDLE_IN_TRANSACTION_SESSION_TIMEOUT)
    workers = Workers(url, folder, extra_env={})
    watch = ProcessWatch(folder)
    problems: list[str] = []
    try:
        async with watch.looking():
            worker = workers.start(programs.locator_of(crew), name=crew.value.lower())
            async with open_app(programs.definitions_of(crew), url) as app:
                await serving_worker_id(app, worker.pid)
                run = CrewRun(crew=crew, app=app, worker=worker, watch=watch)
                sights = await (_show_main if crew is Crew.MAIN else _show_beside_each_other)(run, cases)
                if crew is not Crew.DRAINS:
                    problems.append(await run.has_a_child_for_each_seat())
            problems.extend(await asyncio.to_thread(workers.close))
    finally:
        await asyncio.to_thread(workers.close)
        print(workers.tails())
        drop_temp_database(admin_url, name)
    bodies = watch.bodies()
    return Shown(
        sights=sights,
        bodies=bodies,
        in_one_run=side_by_side_in_a_run(bodies, watch.lives()),
        on_one_seat=side_by_side_in_a_process(bodies, watch.lives()),
        crews={crew: '\n'.join(filter(None, problems))},
    )


async def show_all(cases: Sequence[Case], folder: Path) -> Shown:
    """Runs all `cases`, each with the worker that it needs. The workers run beside each other."""
    by_crew = {crew: [case for case in cases if programs.crew_of(case) is crew] for crew in Crew}
    for crew in by_crew:
        (folder / crew.value).mkdir()
    shown = await asyncio.gather(
        *(_show_crew(crew, own, folder / crew.value) for crew, own in by_crew.items() if own)
    )
    return Shown(
        sights={name: sight for one in shown for name, sight in one.sights.items()},
        bodies=[body for one in shown for body in one.bodies],
        in_one_run=[pair for one in shown for pair in one.in_one_run],
        on_one_seat=[pair for one in shown for pair in one.on_one_seat],
        crews={crew: problem for one in shown for crew, problem in one.crews.items()},
    )
