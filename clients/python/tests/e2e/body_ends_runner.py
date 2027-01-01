"""Runs the cases of how a body ends against live workers, and gives what each case did."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import itertools
import signal
import time
from collections.abc import AsyncGenerator, Callable, Coroutine, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Final, assert_never

import psycopg

import perennial
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e import body_ends_programs as programs
from tests.e2e.body_ends_cases import Beside, BodyKind, Case, ChildAfter, Does, SeatKind, Stop, Then, seat_of
from tests.e2e.body_ends_checks import (
    SEAT_IS_TAKEN_WITHIN,
    StartedBeside,
    started_beside_its_own_run,
    started_without_a_free_seat,
)
from tests.e2e.body_ends_lines import FILE_OF_LINES, Body, LineReader, lives
from tests.e2e.body_ends_programs import Crew, DurableRun, StepOfARun, TaskRun, Work
from tests.e2e.scenarios.harness import WorkerProcess, Workers, open_app, serving_worker_id, when_range_open
from tests.e2e.scenarios.invariants import HistoryEvents, events_of, history, steps, task_run_id_of_step

RUN_ENDS_WITHIN: Final[timedelta] = timedelta(seconds=60)
"""How long a run of a case may take on a loaded machine. The longest one needs about 15 s: the time limit of a wake-up, its
cancel grace of 5 s, a new child, and the next wake-up."""
RUN_ENDS_AFTER_A_DRAIN_WITHIN: Final[timedelta] = timedelta(seconds=180)
"""The same for a run that waits for a drain: another worker starts first, and the body waits for its stop up to 150 s."""
BODY_STARTS_WITHIN: Final[float] = 30.0
WORKER_ENDS_WITHIN: Final[float] = 30.0
CHILD_ENDS_WITHIN: Final[float] = 30.0
"""Seconds. Above the drain time that the workers of the suite give a child that is replaced."""
CHILD_SERVES_ON_FOR: Final[float] = 2.0
"""Seconds after the last body of a case in which a child that stays is still there. A child that is replaced ends at once
when it holds no other run."""
BETWEEN_TWO_LOOKS: Final[float] = 0.05
BETWEEN_TWO_FOLLOWERS: Final[float] = 0.3
"""Seconds. Engine tuning: more followers find a seat that is free too early sooner, and take more seats from the cases."""
WAITING_FOR_EACH_SEAT: Final[int] = 2
"""Followers that wait beside those that hold a seat. While one of them learns of its end and is sent again, the other waits."""
LINES_OF_WORKERS: Final[tuple[tuple[Crew, ...], ...]] = (
    (Crew.ONE_SEAT,),
    (Crew.MAIN, Crew.SHORT_WAKE_UPS),
    (Crew.TWO_SEATS, Crew.DRAINS),
)
"""The workers of a line run one after the other, and the lines beside each other. The start of a child takes about a second of
a processor: with all workers at once, a case that waits for a new child would wait for the children of the others first."""
CASES_AT_ONCE: Final[int] = 6
"""The cases that the main worker runs beside each other. It has more seats of each kind than these cases need."""


# --- which worker runs which case


@dataclass(frozen=True)
class Showing:
    """One case on one worker."""

    case: Case
    crew: Crew

    def __str__(self) -> str:
        return f'{self.case.id}-{self.crew.value.lower()}'


def showings_of(cases: Sequence[Case]) -> tuple[Showing, ...]:
    in_two_seats_too = programs.cases_that_leave_work_in_a_child_that_stays(cases)
    return (
        *(Showing(case, crew) for case in cases for crew in programs.crews_of(case)),
        *(Showing(case, Crew.TWO_SEATS) for case in in_two_seats_too),
    )


# --- what a case did


@dataclass(frozen=True)
class EndedAt:
    """The first recorded end of what the first body worked for: its attempt, its wake-up, or its run."""

    at: float


@dataclass(frozen=True)
class EndComesFirst:
    """The body ended its run. The run ends at once, and the seat waits for the work that the body left."""


@dataclass(frozen=True)
class WakeUpGoesOn:
    """The body has no recorded end: the next body ran in the same wake-up. `ended_at`: the end of that wake-up."""

    ended_at: float


type RecordedEnd = EndedAt | EndComesFirst | WakeUpGoesOn


@dataclass(frozen=True)
class Sight:
    """What the suite saw of a case. `first_end`: the code of the first attempt, or the end of the first wake-up. `end`: the
    end of the run. `child`: what became of the child of the first body. `statements`: the bodies whose statement took effect."""

    first_end: str
    recorded: RecordedEnd
    end: str
    child: ChildAfter
    statements: tuple[int, ...]


@dataclass(frozen=True)
class NotSeen:
    """The case did not run to its end."""

    why: str


@dataclass(frozen=True)
class CrewShown:
    """What the cases of one worker did. `sent_at`: when each follower was sent. `problems`: what went wrong beside the cases."""

    crew: Crew
    sights: Mapping[str, Sight | NotSeen]
    bodies: Sequence[Body]
    sent_at: Mapping[str, float]
    problems: Sequence[str]

    @functools.cached_property
    def beside_their_own_run(self) -> Sequence[StartedBeside]:
        return started_beside_its_own_run(self.bodies)

    @functools.cached_property
    def without_a_free_seat(self) -> Sequence[StartedBeside]:
        return started_without_a_free_seat(self.bodies, self.seats_of_each_process())

    def bodies_of(self, case: Case) -> list[Body]:
        return [body for body in self.bodies if body.run == case.id]

    def followers(self, kind: SeatKind) -> list[Body]:
        return [body for body in self.bodies if body.case == follower_case(kind)]

    def seats_of_each_process(self) -> dict[int, int]:
        """The seats of the child in each process. An isolated child has one; isolated followers came to each."""
        isolated = {body.pid for body in self.followers(SeatKind.ISOLATED)}
        return {body.pid: 1 if body.pid in isolated else programs.children_of(self.crew).seats for body in self.bodies}


def follower_case(kind: SeatKind) -> str:
    return f'{kind.value}-follower'


def _code_of(attempt: perennial.AttemptEnded) -> str:
    match attempt.end:
        case perennial.AttemptCompleted():
            return 'COMPLETED'
        case perennial.AttemptCancelled():
            return 'CANCELLED'
        case perennial.AttemptEndedByEngine(code=code):
            return code.value
        case perennial.AttemptFailed() as failed:
            return str(failed)
        case _:
            assert_never(attempt.end)


def _end_of_run(outcome: object) -> str:  # SAFETY: a wait answers one closed union for each form of a run; this function names the ends that a case can have
    match outcome:
        case perennial.Completed():
            return 'COMPLETED'
        case perennial.NotCompleted(perennial.Cancelled()):
            return 'CANCELLED'
        case _:
            return str(outcome)


def events_with_times[E: perennial.WorkflowRunEvent](events: HistoryEvents, kind: type[E]) -> list[tuple[datetime, E]]:
    return [(at, event) for at, event in events if isinstance(event, kind)]


def _statements_of(url: str, run: str) -> tuple[int, ...]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute('SELECT number FROM statements_of_bodies WHERE run = %s ORDER BY number', (run,)).fetchall()
    return tuple(int(number) for (number,) in rows)


# --- the run of one worker


@dataclass
class CrewRun:
    """One worker of the suite with its database, while it runs its cases."""

    crew: Crew
    app: perennial.AsyncPerennial
    workers: Workers
    worker: WorkerProcess
    database_url: str
    reader: LineReader
    folder: Path
    sent_at: dict[str, float] = field(default_factory=dict[str, float])
    problems: list[str] = field(default_factory=list[str])

    def _path(self, name: str) -> str:
        return str(self.folder / f'{name}{FILE_OF_LINES}')

    async def _until(self, holds: Callable[[], bool], *, seconds: float, what: str) -> None:
        until = time.monotonic() + seconds
        while not holds():
            assert time.monotonic() < until, f'not within {seconds} s: {what}'
            await asyncio.sleep(BETWEEN_TWO_LOOKS)

    async def _first_body_starts(self, run: str) -> None:
        await self._until(lambda: bool(self.reader.bodies_of_run(run)), seconds=BODY_STARTS_WITHIN, what=f'a body of {run} runs')

    # --- one case

    async def show(self, case: Case) -> Sight | NotSeen:
        """Runs `case`. A failure is an answer: it must not hide the other cases."""
        try:
            return await self._run(case)
        except (AssertionError, perennial.PerennialDefect) as failed:  # kein-slop: ignore[no-swallowed-failure] -- the answer carries the text of the failure, and the test of this case fails with it
            return NotSeen(f'{type(failed).__name__}: {failed}')

    async def _run(self, case: Case) -> Sight:
        if case.beside is Beside.A_RUN_WITH_TIME:
            await self._start_a_neighbour(case)
        work = Work(case=case.id, run=case.id, stop=case.stop, does=case.does, path=self._path(case.id))
        program = programs.program_of(case)
        match program:
            case None:
                raise AssertionError('this client has no program for the case')
            case TaskRun(task=task):
                sent = await when_range_open(lambda: self.app.send(task, work))
                assert isinstance(sent, perennial.Sent), sent
                await self._stop(case, sent.run)
                end = _end_of_run(await self.app.wait(sent.run, max_wait=self._run_ends_within()))
                attempt = await self._first_attempt(sent.run)
                first_end, recorded = _code_of(attempt), EndedAt(attempt.end.ended_at.timestamp())
            case StepOfARun(function=function):
                run = await self._started(function, work)
                await self._stop(case, run)
                end = _end_of_run(await self.app.wait(run, max_wait=self._run_ends_within()))
                step = next(iter(await steps(self.app, run)))
                attempt = await self._first_attempt(perennial.TaskRunRef.of_id(task_run_id_of_step(step)))
                first_end, recorded = _code_of(attempt), EndedAt(await self._end_of_a_step(case, run, attempt))
            case DurableRun(function=function):
                run = await self._started(function, work)
                await self._stop(case, run)
                end = _end_of_run(await self.app.wait(run, max_wait=self._run_ends_within()))
                first_end, recorded = await self._end_of_a_wake_up(case, run, end)
            case _:
                assert_never(program)
        assert self.reader.bodies_of_run(case.id), f'no body of the case wrote a line, and the run ended {end}'
        child = await self._child_after(case)
        statements = await asyncio.to_thread(_statements_of, self.database_url, case.id) if case.body is BodyKind.DATABASE_STEP else ()
        return Sight(first_end=first_end, recorded=recorded, end=end, child=child, statements=statements)

    def _run_ends_within(self) -> timedelta:
        return RUN_ENDS_AFTER_A_DRAIN_WITHIN if self.crew is Crew.DRAINS else RUN_ENDS_WITHIN

    async def _started(self, function: programs.DurableProgram, work: Work) -> perennial.DurableRunRef[Work, int, None]:
        started = await when_range_open(lambda: self.app.start(function, work))
        assert isinstance(started, perennial.Started), started
        return started.run

    async def _stop(self, case: Case, run: perennial.AnyTaskRunRef | perennial.AnyWorkflowRunRef) -> None:
        """Asks the first body to stop, when the case does it from outside. The drain is one for all cases of a worker."""
        if case.stop is not Stop.OPERATOR_CANCEL:
            return
        await self._first_body_starts(case.id)
        if isinstance(run, perennial.TaskRunRef):
            cancelled = await self.app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='the case stops it')
        else:
            cancelled = await self.app.cancel(
                run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='the case stops it'
            )
        assert isinstance(cancelled, perennial.Applied), cancelled
        Path(self._path(case.id)).with_suffix('.cancelled').touch()

    async def drain(self, cases: Sequence[Case]) -> None:
        """Stops the worker when the first body of each of `cases` runs and another worker serves. A body that does not start, and
        a worker that does not end by itself, are problems of the worker: they must not hide what the cases did."""
        try:
            for case in cases:
                await self._first_body_starts(case.id)
            other = self.workers.start(programs.WORKER_AFTER_THE_DRAIN, name='after-the-drain')
            _ = await serving_worker_id(self.app, other.pid)
        except AssertionError as failed:
            self.problems.append(f'the drain came too early: {failed}')
        self.worker.process.send_signal(signal.SIGTERM)
        until = time.monotonic() + WORKER_ENDS_WITHIN
        while self.worker.alive() and time.monotonic() < until:
            await asyncio.sleep(BETWEEN_TWO_LOOKS)
        if self.worker.process.poll() != 0:
            self.problems.append(f'the worker did not end by itself with 0 after its signal: {self.worker.process.returncode}')

    async def _first_attempt(self, run: perennial.AnyTaskRunRef) -> perennial.AttemptEnded:
        found = await self.app.attempts(run)
        assert isinstance(found, perennial.Found), found
        first = next((attempt for attempt in found.value if attempt.number == 1), None)
        assert isinstance(first, perennial.AttemptEnded), f'the first attempt has no end: {found.value}'
        return first

    async def _end_of_a_step(self, case: Case, run: perennial.AnyWorkflowRunRef, attempt: perennial.AttemptEnded) -> float:
        """The end of an inline step waits for its body, and the end of its wake-up also for the work that the body left. The
        body of a database step is in the transaction of its attempt, whose record has the time of the begin."""
        wake_up = (await self._first_wake_up(run)).ended_at.timestamp()
        is_inline = case.body in (BodyKind.INLINE_STEP, BodyKind.BLOCKING_INLINE_STEP)
        return min(attempt.end.ended_at.timestamp(), wake_up) if is_inline and case.does is not Does.LEAVES_WORK else wake_up

    async def _end_of_a_wake_up(self, case: Case, run: perennial.AnyWorkflowRunRef, end: str) -> tuple[str, RecordedEnd]:
        """The end of the first body of a durable function, and the first recorded end of what it worked for."""
        if case.stop is Stop.NOTHING and case.then is Then.NOTHING:
            return end, EndComesFirst()
        wake_up = await self._first_wake_up(run)
        # A wake-up that ends its run has the end of the run.
        first_end = end if wake_up.ended_how is perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED else wake_up.ended_how.value
        ended_at = wake_up.ended_at.timestamp()
        match case.then:
            case Then.NOTHING:
                run_ended_at, _ = next(iter(events_with_times(await history(self.app, run), perennial.WorkflowRunEndedEvent)))
                return first_end, EndedAt(min(run_ended_at.timestamp(), ended_at))
            case Then.SAME_WAKE_UP:
                return first_end, WakeUpGoesOn(ended_at)
            case Then.RETRY | Then.NEXT_WAKE_UP | Then.NEXT_WAKE_UP_WITH_NO_BODY:
                return first_end, EndedAt(ended_at)
            case _:
                assert_never(case.then)

    async def _first_wake_up(self, run: perennial.AnyWorkflowRunRef) -> perennial.WakeUpEndedEvent:
        ended = events_of(await history(self.app, run), perennial.WakeUpEndedEvent)
        assert ended, f'no wake-up of {run} has an end'
        return min(ended, key=lambda event: event.ended_at)

    async def _child_after(self, case: Case) -> ChildAfter:
        """What became of the child of the first body. It is read when no body of the case runs any more. A child stays when it
        lives for a while after that, or when it ran something else since then."""

        def over(body: Body) -> bool:
            return body.wrote_its_end or not lives(body.pid)

        await self._until(
            lambda: all(map(over, self.reader.bodies_of_run(case.id))),
            seconds=CHILD_ENDS_WITHIN,
            what='each body of the case wrote its end or lost its process',
        )
        first, *_ = self.reader.bodies_of_run(case.id)
        if case.stop is Stop.WORKER_DRAIN:
            # The child ends with its worker. It stayed when the body reached its end in it.
            return ChildAfter.STAYS if first.wrote_its_end else ChildAfter.REPLACED
        until = time.monotonic() + (CHILD_SERVES_ON_FOR if case.child is ChildAfter.STAYS else CHILD_ENDS_WITHIN)
        while time.monotonic() < until:
            if any(line.at > first.last_line_at for line in self.reader.starts_in(first.pid)):
                return ChildAfter.STAYS
            if not lives(first.pid):
                return ChildAfter.REPLACED
            await asyncio.sleep(BETWEEN_TWO_LOOKS)
        return ChildAfter.STAYS

    async def a_run_follows(self, case: Case) -> None:
        """Waits until a follower starts after the last line of the first body of `case`, or until none came in time: the check
        of the case then says so."""

        def followed() -> bool:
            bodies = self.reader.bodies_of_run(case.id)
            followers = [body for body in self.reader.bodies() if body.case == follower_case(seat_of(case.body))]
            return bool(bodies) and any(body.started_at >= bodies[0].last_line_at for body in followers)

        until = time.monotonic() + SEAT_IS_TAKEN_WITHIN + CHILD_SERVES_ON_FOR
        while time.monotonic() < until and not followed():
            await asyncio.sleep(BETWEEN_TWO_LOOKS)

    # --- the runs beside the cases

    async def _start_a_neighbour(self, case: Case) -> None:
        """Gives `case` a run beside it: the only child of its kind has two seats."""
        name = f'neighbour-of-{case.id}'
        task = programs.thread_neighbour if seat_of(case.body) is SeatKind.THREAD else programs.neighbour
        sent = await self.app.send(task, Work(case='neighbour', run=name, stop=Stop.NOTHING, does=Does.RETURNS, path=self._path(name)))
        assert isinstance(sent, perennial.Sent), sent
        await self._first_body_starts(name)

    async def _send_a_follower(self, kind: SeatKind, name: str) -> perennial.AnyTaskRunRef:
        work = Work(case=follower_case(kind), run=name, stop=Stop.NOTHING, does=Does.RETURNS, path=self._path(f'{kind.value}-followers'))
        self.sent_at[name] = time.time()
        sent = await self.app.send(programs.FOLLOWERS[kind], work)
        assert isinstance(sent, perennial.Sent), f'the follower {name} was refused: {sent}'
        return sent.run

    async def _steady_followers(self) -> None:
        for number in itertools.count(1):
            sends = (self._send_a_follower(kind, f'{follower_case(kind)}-{number}') for kind in SeatKind)
            _ = await asyncio.gather(asyncio.sleep(BETWEEN_TWO_FOLLOWERS), *sends)

    async def _waiting_followers(self, kind: SeatKind, lane: int) -> None:
        for number in itertools.count(1):
            run = await self._send_a_follower(kind, f'{follower_case(kind)}-{lane}-{number}')
            _ = await self.app.wait(run, max_wait=RUN_ENDS_WITHIN)

    @contextlib.asynccontextmanager
    async def _beside(self, sends: Iterable[Coroutine[None, None, None]]) -> AsyncGenerator[None]:
        """Runs `sends` beside the block. One that fails before the end of the block is a problem of the worker."""
        running = [asyncio.create_task(send) for send in sends]
        try:
            yield
        finally:
            for send in running:
                send.cancel()
            for ended in await asyncio.gather(*running, return_exceptions=True):
                if not isinstance(ended, asyncio.CancelledError):
                    self.problems.append(f'the short runs of {self.crew.value} stopped: {ended}')

    def followed(self) -> contextlib.AbstractAsyncContextManager[None]:
        """A short run for each kind of seat, all the time: each one wakes the worker, which then claims what is due."""
        return self._beside([self._steady_followers()])

    def wanted(self) -> contextlib.AbstractAsyncContextManager[None]:
        """Short runs that always wait for each seat of the worker."""
        lanes = programs.children_of(self.crew).seats + WAITING_FOR_EACH_SEAT
        return self._beside(self._waiting_followers(kind, lane) for kind in SeatKind for lane in range(lanes))

    async def missing_children(self) -> list[str]:
        """A text when the worker has fewer child processes than its settings say."""
        wanted = programs.children_of(self.crew).count
        until = time.monotonic() + CHILD_ENDS_WITHIN
        found = len(self.worker.descendants())
        while found < wanted and time.monotonic() < until:
            await asyncio.sleep(BETWEEN_TWO_LOOKS)
            found = len(self.worker.descendants())
        return [] if found >= wanted else [f'the worker has {found} child processes, not {wanted}']


# --- the order of the cases


async def _show_beside_each_other(run: CrewRun, cases: Sequence[Case]) -> dict[str, Sight | NotSeen]:
    places = asyncio.Semaphore(CASES_AT_ONCE)

    async def show(case: Case) -> tuple[str, Sight | NotSeen]:
        async with places:
            return case.id, await run.show(case)

    return dict(await asyncio.gather(*map(show, cases)))


async def _show_in_turn(run: CrewRun, cases: Sequence[Case]) -> dict[str, Sight | NotSeen]:
    """One case after the other: each has the seats of its kind, and the runs that wait for them, for itself."""
    sights: dict[str, Sight | NotSeen] = {}
    for case in cases:
        sights[case.id] = await run.show(case)
        await run.a_run_follows(case)
    return sights


async def _show_in_two_seats(run: CrewRun, cases: Sequence[Case]) -> dict[str, Sight | NotSeen]:
    """The cases of each kind of seat in turn, and the kinds beside each other: each kind has a child of its own."""
    by_kind = [[case for case in cases if seat_of(case.body) is kind] for kind in SeatKind]
    shown = await asyncio.gather(*(_show_in_turn(run, own) for own in by_kind))
    return {name: sight for sights in shown for name, sight in sights.items()}


async def _sights_of(run: CrewRun, cases: Sequence[Case]) -> dict[str, Sight | NotSeen]:
    match run.crew:
        case Crew.MAIN:
            # First the case that needs a child which ran nothing before. Then the one that keeps its isolated child: later, the
            # retry of a body that got stuck runs alone in a new child, and an idle isolated child leaves for it.
            fresh = [case for case in cases if programs.needs_a_fresh_child(case)]
            keeps = [case for case in cases if programs.keeps_its_isolated_child(case)]
            sights = await _show_beside_each_other(run, fresh)
            async with run.followed():
                sights |= await _show_beside_each_other(run, keeps)
                return sights | await _show_beside_each_other(run, [case for case in cases if case not in (*fresh, *keeps)])
        case Crew.SHORT_WAKE_UPS:
            async with run.followed():
                return await _show_beside_each_other(run, cases)
        case Crew.ONE_SEAT:
            async with run.wanted():
                return await _show_in_turn(run, cases)
        case Crew.TWO_SEATS:
            async with run.wanted():
                return await _show_in_two_seats(run, cases)
        case Crew.DRAINS:
            async with run.followed():
                sights, _ = await asyncio.gather(_show_beside_each_other(run, cases), run.drain(cases))
                return sights
        case _:
            assert_never(run.crew)


def _make_the_table_of_statements(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as connection:
        _ = connection.execute(programs.TABLE_OF_STATEMENTS)


async def _show_crew(crew: Crew, cases: Sequence[Case], folder: Path) -> CrewShown:
    folder.mkdir()
    idle_timeout = programs.idle_in_transaction_timeout_of(crew)
    admin_url, name, url = await asyncio.to_thread(create_temp_database, idle_in_transaction_timeout=idle_timeout)
    workers = Workers(url, folder, extra_env={})
    reader = LineReader(folder)
    try:
        worker = workers.start(programs.locator_of(crew), name=crew.value.lower())
        async with open_app(programs.definitions_of(crew), url) as app:
            _ = await serving_worker_id(app, worker.pid)
            await asyncio.to_thread(_make_the_table_of_statements, url)
            run = CrewRun(crew=crew, app=app, workers=workers, worker=worker, database_url=url, reader=reader, folder=folder)
            sights = await _sights_of(run, cases)
            missing = [] if worker.process.poll() == 0 else await run.missing_children()
        left_behind = await asyncio.to_thread(workers.close)
    finally:
        _ = await asyncio.to_thread(workers.close)
        print(workers.tails())
        await asyncio.to_thread(drop_temp_database, admin_url, name)
    problems = [*run.problems, *missing, *left_behind]
    return CrewShown(crew=crew, sights=sights, bodies=reader.bodies(), sent_at=run.sent_at, problems=problems)


async def show_all(showings: Sequence[Showing], folder: Path) -> Mapping[Crew, CrewShown]:
    """Runs all `showings` on their workers (`LINES_OF_WORKERS`)."""

    async def show_line(crews: Sequence[Crew]) -> list[CrewShown]:
        cases = {crew: [showing.case for showing in showings if showing.crew is crew] for crew in crews}
        return [await _show_crew(crew, own, folder / crew.value) for crew, own in cases.items() if own]

    lines = await asyncio.gather(*map(show_line, LINES_OF_WORKERS))
    return {one.crew: one for line in lines for one in line}
