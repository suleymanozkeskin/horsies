# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Reads of every page of a run, and the invariant checks of the catalog.

Each check reads public surfaces (the app's reads) and the ledger, and raises AssertionError naming the subject and
the difference. Expected values come from the scenario's own specification, never from the reads under test.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Set as AbstractSet
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Final, cast, overload

import perennial

import perennial.sets
from perennial._class_markers import error_code_of
from tests.e2e.scenarios import ledger

type HistoryEvents = list[tuple[datetime, perennial.WorkflowRunEvent]]
type AttemptTuple = tuple[perennial.AttemptFacts, ...]
type AnyDefinition = perennial.AnyTask | perennial.AnyWorkflow
type WorkflowWaitOutcome = perennial.sets.DurableWaitOutcome[object, object] | perennial.sets.GraphWaitOutcome[object]

PAGE_SIZE: Final = 1_000
"""The largest page of a read (the API bound); a scenario's runs have far fewer events or steps."""

PAGE_BOUND: Final = 100
"""The most pages that one read follows: 100,000 items, far above any scenario; more is a defect of the read."""

FEED_END_BOUND: Final = timedelta(seconds=30)
"""How long the feed read waits for the end event of a run whose end is already readable through `app.wait`: the end
event is written in the end transaction, so only a loaded machine can delay the read."""

FEED_READ_WAIT: Final = timedelta(seconds=1)
"""One read of the feed waits this long for events: the end event is already committed when this check runs."""


async def history(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> HistoryEvents:
    """Every event of a workflow run, in order."""
    events: HistoryEvents = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.history(run, page_size=PAGE_SIZE, after=after)
        assert isinstance(found, perennial.Found), f'history of {run.id}: {found}'
        events.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return events
    raise AssertionError(f'history of {run.id}: more than {PAGE_BOUND} pages')


async def steps(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> list[Any]:  # kein-slop: ignore[no-any-returns] -- the step facts carry different run/outcome fields by variant; scenario readers narrow them with isinstance and check the variant
    """Every step of a workflow run, in order (empty while a graph is not built)."""
    facts: list[Any] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.steps(run, page_size=PAGE_SIZE, after=after)
        if isinstance(found, perennial.NotRead) and isinstance(found.reason, perennial.GraphNotBuiltYet):
            return []
        assert isinstance(found, perennial.Found), f'steps of {run.id}: {found}'
        facts.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return facts
    raise AssertionError(f'steps of {run.id}: more than {PAGE_BOUND} pages')


async def attempts(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> Any:  # kein-slop: ignore[no-any-returns] -- the attempt facts are a closed union whose retained end fields differ by variant; scenario readers narrow them with isinstance and check the variant
    found = await app.attempts(run)
    assert isinstance(found, perennial.Found), f'attempts of {run.id}: {found}'
    return found.value


def events_of[E: perennial.WorkflowRunEvent](events: HistoryEvents, kind: type[E]) -> list[E]:
    return [event for _, event in events if isinstance(event, kind)]


def step_has_run(facts: perennial.StepFacts) -> perennial.StepHasRun:
    """The run that a step made; raises AssertionError when the step made none or has no run."""
    match facts:
        case perennial.StepOpen(run=run) | perennial.StepEnded(run=run):
            assert isinstance(run, perennial.StepHasRun), f'step {facts} made no run'
            return run
        case perennial.StepSkipped() | perennial.StepKeptRunning():
            raise AssertionError(f'step {facts} has no run')


def task_run_id_of_step(facts: perennial.StepFacts) -> perennial.TaskRunId:
    """The task run id of a step that made a task run."""
    run = step_has_run(facts).run_id
    assert isinstance(run, perennial.TaskRunId), f'step run {run} is not a task run'
    return run


def workflow_run_id_of_step(facts: perennial.StepFacts) -> perennial.WorkflowRunId:
    """The workflow run id of a step that made a child workflow run."""
    run = step_has_run(facts).run_id
    assert isinstance(run, perennial.WorkflowRunId), f'step run {run} is not a workflow run'
    return run


@overload
async def step_run_id[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, step: int | str, definition: perennial.Task[In, T, E]
) -> perennial.TaskRunId | None: ...


@overload
async def step_run_id[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, step: int | str, definition: perennial.DurableFunction[In, T, E]
) -> perennial.WorkflowRunId | None: ...


@overload
async def step_run_id[In, T](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, step: int | str, definition: perennial.Graph[In, T]
) -> perennial.WorkflowRunId | None: ...


@overload
async def step_run_id(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, step: int | str, definition: AnyDefinition
) -> Any: ...  # kein-slop: ignore[no-any-returns] -- the broad overload serves definitions whose kind is chosen at run time; the concrete overloads give the exact run id


def ref_of_definition(
    definition: Any,  # SAFETY: the definition is a task, durable function or graph of the scenario; the caller's ref_of call and the runtime match choose its form
    made: perennial.TaskRunId | perennial.WorkflowRunId,
) -> Any:  # kein-slop: ignore[no-any-returns] -- the ref form follows the definition kind chosen at run time; the concrete scenario definitions keep their own typed refs
    """The ref of `definition` for the run id `made`, once the step made it."""
    match definition:
        case perennial.Task():
            assert isinstance(made, perennial.TaskRunId), made
            return definition.ref(made)
        case perennial.DurableFunction():
            assert isinstance(made, perennial.WorkflowRunId), made
            return definition.ref(made)
        case perennial.Graph():
            assert isinstance(made, perennial.WorkflowRunId), made
            return definition.ref(made)
        case _:
            raise AssertionError(f'not a workflow or task definition: {definition!r}')


async def step_run_id(
    app: perennial.AsyncPerennial,
    run: perennial.AnyWorkflowRunRef,
    step: int | str,
    definition: Any,  # SAFETY: the overloads of step_run_id tie the definition kind to the run form; app.step has one overload per pair and each returns the state whose facts carry the run
) -> perennial.TaskRunId | perennial.WorkflowRunId | None:
    """The run that a step or a node made, or None while it has made none."""
    # SAFETY: the overloads of step_run_id tie the definition kind to the run form; app.step has one overload per pair and each returns the state whose facts carry the run
    read = cast(
        'perennial.sets.DurableStepReadOutcome[perennial.StepState[object, object, object]]',
        await app.step(run, step, definition),  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the overloads of step_run_id tie the definition kind to the run form; app.step has one overload per pair and each returns the state whose facts carry the run
    )
    if not isinstance(read, perennial.Found):
        return None
    match read.value.facts:
        case perennial.StepOpen(run=run_facts) | perennial.StepEnded(run=run_facts):
            return run_facts.run_id if isinstance(run_facts, perennial.StepHasRun) else None
        case perennial.StepSkipped() | perennial.StepKeptRunning():
            return None
        case _:
            raise AssertionError(f'step read for {run.id} step {step} gave unexpected facts {read.value.facts!r}')


# --- Invariants


def check_effects_once(url: str, expected: dict[str, set[str]]) -> None:
    """effects_once: the ledger holds exactly the expected effects, and no effect was applied a second time."""
    applied: dict[str, set[str]] = {}
    for effect in ledger.effects(url):
        applied.setdefault(effect.effect, set()).add(effect.key)
    assert applied == {k: v for k, v in expected.items() if v}, f'effects: applied {applied}, expected {expected}'
    repeats = ledger.repeats(url)
    assert repeats == [], f'effects applied a second time: {repeats}'


def check_refusals(url: str, expected: set[tuple[str, str, int]]) -> list[ledger.Refusal]:
    """The effect ledger refused exactly the stale writes named by `(effect, key, attempt)`, each with a fencing
    token strictly below the fence that a later attempt took."""
    refusals = ledger.refusals(url)
    got = {(r.effect, r.key, r.attempt) for r in refusals}
    assert got == expected, f'refused stale writes: {sorted(got)}, expected {sorted(expected)}'
    fences = {(f.effect, f.key): (f.fencing_token, f.attempt) for f in ledger.effects(url)}
    for refusal in refusals:
        assert (refusal.effect, refusal.key) in fences, f'refusal without an applied effect: {refusal}'
        token, attempt = fences[(refusal.effect, refusal.key)]
        assert refusal.fencing_token < token, (
            f'{refusal.effect} {refusal.key}: refused attempt {refusal.attempt} with token {refusal.fencing_token}, '
            f'but the fence token is {token}'
        )
        assert refusal.attempt < attempt, (
            f'{refusal.effect} {refusal.key}: refused attempt {refusal.attempt}, applied attempt {attempt}'
        )
    return refusals


def check_body_starts(url: str, expected: dict[tuple[str, str], int]) -> None:
    """bodies_bounded: each body started exactly as often as the faults and the retry policies give."""
    counted = Counter((start.body, start.key) for start in ledger.body_starts(url))
    assert dict(counted) == expected, f'body starts: {dict(counted)}, expected {expected}'


def check_operation_key_stable(url: str, body: str, key: str) -> str:
    """The attempts of one step carry the same operation key across retries and wake-up replays."""
    starts = [start for start in ledger.body_starts(url, body) if start.key == key]
    assert starts, f'{body} {key}: no body starts'
    keys = {start.operation_key for start in starts}
    assert len(keys) == 1, f'{body} {key}: operation keys differ across attempts: {sorted(keys)}'
    return starts[0].operation_key


def check_wake_ups_serial(events: HistoryEvents) -> list[perennial.WakeUpEndedEvent]:
    """The ended wake-ups of one run never overlap in time and name one generation each."""
    wake_ups = sorted(events_of(events, perennial.WakeUpEndedEvent), key=lambda event: event.began_at)
    for previous, current in zip(wake_ups, wake_ups[1:], strict=False):
        assert current.began_at >= previous.ended_at, (
            f'wake-up of {previous.worker} ended at {previous.ended_at}, '
            f'wake-up of {current.worker} began at {current.began_at}'
        )
    generations = [event.generation for event in wake_ups]
    assert len(generations) == len(set(generations)), f'wake-ups repeat a generation: {generations}'
    return wake_ups


def check_tokens_grow(
    url: str,
    body: str,
    *,
    attempts: Iterable[tuple[Any, ...]] = (),
    attempts_by_key: Mapping[str, tuple[Any, ...]] = {},  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
) -> None:
    """no_overlap, from the ledger: the fencing tokens of the starts of one key strictly grow, attempt by attempt,
    and the body of a later attempt never started before the attempt before it ended, nor before its process was gone
    when a loss ended that attempt (README rule 5).

    `attempts`: optional attempt fact tuples of `app.attempts`; each is also checked with
    `check_attempt_sequence` (the read's begin/end facts). `attempts_by_key`: optional attempt fact tuples by key;
    each key's body starts are also checked against its attempt end times. A loss that ended by recovery or by the
    child process's death ended after that process was gone, so a retry's body start must be at or after that end
    and must run in another process (different pid)."""
    by_key: dict[str, list[ledger.BodyStart]] = {}
    for start in ledger.body_starts(url, body):
        by_key.setdefault(start.key, []).append(start)
    for key, starts in by_key.items():
        ordered = sorted(starts, key=lambda s: s.attempt)
        tokens = [s.fencing_token for s in ordered]
        assert tokens == sorted(set(tokens)), f'{body} {key}: fencing tokens {tokens} do not strictly grow'
        attempts_seen = [s.attempt for s in ordered]
        assert attempts_seen == sorted(set(attempts_seen)), f'{body} {key}: body starts {attempts_seen} repeat an attempt'
        for earlier, later in zip(ordered, ordered[1:], strict=False):
            assert earlier.started_at <= later.started_at, (
                f'{body} {key}: attempt {later.attempt} body started at {later.started_at}, '
                f'before attempt {earlier.attempt} body at {earlier.started_at}'
            )
    for facts in attempts:
        check_attempt_sequence(facts, subject=f'{body} attempts')
    for key, facts in attempts_by_key.items():
        check_attempt_sequence(facts, subject=f'{body} {key} attempts')
        if key in by_key:
            check_attempt_starts(by_key[key], facts, subject=f'{body} {key}')


LOSS_ATTEMPT_CODES: Final = frozenset({
    perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
    perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
    perennial.BuiltInCode.ATTEMPT_PASSED_CHILD_MEMORY_LIMIT,
    perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
    perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
    perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
    perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
    perennial.BuiltInCode.NEIGHBOUR_STUCK,
})
"""The attempt end codes that a process loss ended; the process of such an attempt is gone when its end is written."""

WORKER_LIVED_ON_CODES: Final = frozenset({
    perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
    perennial.BuiltInCode.ATTEMPT_PASSED_CHILD_MEMORY_LIMIT,
    perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
    perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_TIMED_OUT,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_FAILED,
    perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
    perennial.BuiltInCode.NEIGHBOUR_STUCK,
    perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP,
    perennial.BuiltInCode.TASK_STUCK,
    perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT,
})
"""The end codes that a living worker recorded: it saw the child process, the seat or the body end. The next wake-up writes
such a code as the end of a lost inline attempt (`lost_inline_end` in core/durable/src/durable/inline_step.rs), so
the end reads RECOVERY although the worker lived on. A seat lease expires when the worker no longer renews it, so
ATTEMPT_LOST_SEAT_LEASE_EXPIRED is not here."""


def lost_with_its_worker(attempt: perennial.AttemptFacts) -> bool:
    """Whether recovery wrote the end of `attempt` and the end code does not say that its worker lived on."""
    return (
        isinstance(attempt, perennial.AttemptEnded)
        and isinstance(attempt.end, perennial.AttemptEndedByEngine)
        and attempt.end.ended_by is perennial.EndedBy.RECOVERY
        and attempt.end.code not in WORKER_LIVED_ON_CODES
    )


def check_attempt_starts(
    starts: Iterable[ledger.BodyStart], facts: AttemptTuple, *, subject: str
) -> None:
    """no_overlap, from the ledger's starts and the attempt facts: every body start names an attempt of the task run;
    no body of a later attempt began before the attempt before it ended; and when a loss ended an attempt (by recovery
    or by its child process's death), the retry's body began in another process after that end (the process of the
    previous attempt was gone)."""
    ordered = sorted(starts, key=lambda s: s.attempt)
    numbers = {attempt.number for attempt in facts}
    for start in ordered:
        assert start.attempt in numbers, f'{subject}: body start attempt {start.attempt} is not an attempt of the run: {facts}'
    by_attempt = {start.attempt: start for start in ordered}
    for previous, current in zip(facts, facts[1:], strict=False):
        previous_number = previous.number
        current_number = current.number
        if not isinstance(previous, perennial.AttemptEnded) or previous_number == current_number:
            continue
        previous_end = previous.end.ended_at
        current_claimed = current.claimed_at
        assert current_claimed >= previous_end, (
            f'{subject}: attempt {current_number} was claimed at {current_claimed}, '
            f'before attempt {previous_number} ended at {previous_end}'
        )
        if previous_number not in by_attempt or current_number not in by_attempt:
            continue
        previous_start = by_attempt[previous_number]
        current_start = by_attempt[current_number]
        assert current_start.started_at >= previous_end, (
            f'{subject}: attempt {current_number} body started at {current_start.started_at}, '
            f'before attempt {previous_number} ended at {previous_end}'
        )
        loss = (
            isinstance(previous.end, perennial.AttemptEndedByEngine)
            and previous.end.code in LOSS_ATTEMPT_CODES
            and previous.end.ended_by in (perennial.EndedBy.RECOVERY, perennial.EndedBy.WORKER)
        )
        if loss:
            assert current_start.pid != previous_start.pid, (
                f'{subject}: attempt {current_number} body ran in process {current_start.pid}, '
                f'the process of the lost attempt {previous_number} ({previous_start.pid}) was not gone'
            )


async def _list_runs_every_page(
    app: perennial.AsyncPerennial, run_filter: perennial.RunFilter, *, subject: str
) -> list[perennial.RunSummary]:
    """Every run that `run_filter` lists, read across all pages up to `PAGE_BOUND`."""
    items: list[perennial.RunSummary] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.ops.list_runs(run_filter, page_size=PAGE_SIZE, after=after)
        assert isinstance(found, perennial.Found), f'{subject}: {found}'
        items.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return items
    raise AssertionError(f'{subject}: more than {PAGE_BOUND} pages')


async def every_workflow_run(app: perennial.AsyncPerennial, workflow: perennial.AnyWorkflow | str) -> list[perennial.RunSummary]:
    """Every run of `workflow`, each run once. The ended runs are read last: a run that ends between the lists is in two of
    them, and its ended row counts."""
    rows: dict[object, perennial.RunSummary] = {}
    for run_filter in (
        perennial.RunFilter.open_workflow_runs(workflow=workflow),
        perennial.RunFilter.quarantined_workflow_runs(workflow=workflow),
        perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, workflow=workflow),
    ):
        for row in await _list_runs_every_page(app, run_filter, subject='the runs of one workflow'):
            rows[row.run_id] = row
    return list(rows.values())


async def open_wake_up_count(app: perennial.AsyncPerennial) -> int:
    """The number of wake-ups that live workers report as running now."""
    health = await app.ops.health()
    assert isinstance(health, perennial.Found), health
    return sum(
        facts.wake_ups_running
        for facts in health.value.workers
        if isinstance(facts, perennial.WorkerFacts) and facts.state is perennial.WorkerStateCode.LIVE
    )


async def check_no_stuck_run(app: perennial.AsyncPerennial) -> None:
    """no_stuck_run: no task run is claimed or running, no task run waits for a workflow run, no workflow run is open
    (in any open or quarantine state), and no wake-up is open on a live worker."""
    live = await _list_runs_every_page(app, perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING})), subject='live task runs')
    assert live == [], f'task runs still claimed or running: {live}'
    for kind, run_filter in (
        ('open', perennial.RunFilter.open_workflow_runs()), ('quarantined', perennial.RunFilter.quarantined_workflow_runs()),
    ):
        found = await _list_runs_every_page(app, run_filter, subject=f'{kind} workflow runs')
        assert found == [], f'workflow runs still {kind}: {found}'
    for task_code in (perennial.TaskRunStateCode.WAITING, perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN):
        waiting = await _list_runs_every_page(
            app, perennial.RunFilter.open_task_runs(states=frozenset({task_code})), subject=f'task runs in {task_code.value}'
        )
        assert waiting == [], f'task runs still {task_code.value}: {waiting}'
    deadline = time.monotonic() + FEED_END_BOUND.total_seconds()
    running_wake_ups = await open_wake_up_count(app)
    while running_wake_ups > 0 and time.monotonic() < deadline:
        await asyncio.sleep(FEED_READ_WAIT.total_seconds())
        running_wake_ups = await open_wake_up_count(app)
    assert running_wake_ups == 0, f'{running_wake_ups} wake-ups still open on live workers'


async def draining_children(app: perennial.AsyncPerennial) -> list[perennial.ChildProcessFacts]:
    """The child processes that the live workers report DRAINING (they take no new work) and that hold occupants."""
    health = await app.ops.health()
    assert isinstance(health, perennial.Found), health
    return [
        child
        for worker in health.value.workers
        if isinstance(worker, perennial.WorkerFacts) and worker.state is perennial.WorkerStateCode.LIVE
        for child in worker.child_processes
        if child.state == 'DRAINING' and child.occupants > 0
    ]


class SignalResolution(Enum):
    """How one accepted signal resolves: consumed by a wait, or left in the buffer at the end."""

    CONSUMED = 'CONSUMED'
    NOT_CONSUMED_AT_END = 'NOT_CONSUMED_AT_END'


async def check_signals_once(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, expected: list[tuple[perennial.SignalDelivery, SignalResolution]]
) -> None:
    """signals_once: the accepted signals of a run, in order, each with its delivery and its expected resolution,
    resolved exactly once after its acceptance, in event order and per signal name."""
    events = await history(app, run)
    accepted_events = events_of(events, perennial.SignalAcceptedEvent)
    accepted = [e.delivery for e in accepted_events]
    expected_deliveries = [delivery for delivery, _ in expected]
    assert accepted == expected_deliveries, f'{run.id}: accepted {accepted}, expected {expected_deliveries}'
    expected_consumed: Counter[str] = Counter()
    expected_left: Counter[str] = Counter()
    for (_, resolution), event in zip(expected, accepted_events, strict=True):
        match resolution:
            case SignalResolution.CONSUMED:
                expected_consumed[event.signal] += 1
            case SignalResolution.NOT_CONSUMED_AT_END:
                expected_left[event.signal] += 1
    accepted_by_name: Counter[str] = Counter()
    consumed_by_name: Counter[str] = Counter()
    left_by_name: Counter[str] = Counter()
    consumed: list[perennial.SignalConsumedEvent] = []
    for _, event in events:
        match event:
            case perennial.SignalAcceptedEvent():
                accepted_by_name[event.signal] += 1
            case perennial.SignalConsumedEvent():
                assert accepted_by_name[event.signal] > consumed_by_name[event.signal] + left_by_name[event.signal], (
                    f'{run.id}: SignalConsumed for signal {event.signal!r} has no earlier accepted signal: {event}'
                )
                consumed_by_name[event.signal] += 1
                consumed.append(event)
            case perennial.SignalNotConsumedAtEndEvent():
                assert accepted_by_name[event.signal] > consumed_by_name[event.signal] + left_by_name[event.signal], (
                    f'{run.id}: SignalNotConsumedAtEnd for signal {event.signal!r} has no earlier accepted signal: '
                    f'{event}'
                )
                left_by_name[event.signal] += 1
            case _:  # kein-slop: ignore[no-silent-wildcard-case] -- the other workflow events are not signal events
                pass
    assert consumed_by_name == expected_consumed, (
        f'{run.id}: consumed {dict(consumed_by_name)}, expected {dict(expected_consumed)}'
    )
    assert left_by_name == expected_left, (
        f'{run.id}: left at end {dict(left_by_name)}, expected {dict(expected_left)}'
    )
    for name, count in accepted_by_name.items():
        assert consumed_by_name[name] + left_by_name[name] == count, (
            f'{run.id}: {count} accepted {name!r} signals, '
            f'{consumed_by_name[name] + left_by_name[name]} resolved'
        )
    assert len({e.step for e in consumed}) == len(consumed), f'{run.id}: one step consumed two signals: {consumed}'


async def end_event(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> perennial.WorkflowRunEndedEvent:
    ends = events_of(await history(app, run), perennial.WorkflowRunEndedEvent)
    assert len(ends) == 1, f'{run.id}: {len(ends)} end events'
    return ends[0]


async def feed_end_event(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> perennial.WorkflowRunEndedEvent:
    """The one end event of `run` in the sequenced feed; read by a fresh reader from the oldest event and compared
    with the history end event. Raises if the feed does not hold the end event within `FEED_END_BOUND`."""
    reader = f'oc1-feed-{uuid.uuid4().hex}'
    registered = await app.feed.register(reader, start=perennial.FeedStart.OLDEST, max_lag=timedelta(minutes=5))
    match registered:
        case perennial.ReaderRegistered() as ok:
            position = ok.position
        case perennial.ReaderAlreadyRegistered() as already:
            position = already.position
        case _:
            raise AssertionError(f'{run.id}: feed reader {reader} not registered: {registered}')
    try:
        deadline = time.monotonic() + FEED_END_BOUND.total_seconds()
        found: perennial.WorkflowRunEndedEvent | None = None
        while True:
            read = await app.feed.acknowledge_and_read(reader, acknowledge_to=position, max_wait=FEED_READ_WAIT)
            match read:
                case perennial.FeedWindow(events=events, last_position=last_position):
                    position = last_position
                    ends = [
                        item.event for item in events
                        if isinstance(item.event, perennial.WorkflowRunEndedEvent) and item.event.run_id == run.id
                    ]
                    if len(ends) > 1 or (ends and found is not None):
                        raise AssertionError(f'{run.id}: more than one end event in the feed: {found}, {ends}')
                    if ends:
                        found = ends[0]
                case perennial.FeedEmpty(position=last_position):
                    position = last_position
                    if found is not None:
                        return found
                case _:
                    raise AssertionError(f'{run.id}: feed read failed: {read}')
            if time.monotonic() >= deadline:
                if found is not None:
                    return found
                raise AssertionError(f'{run.id}: no end event in the feed within {FEED_END_BOUND.total_seconds()} s')
    finally:
        removed = await app.feed.unregister(reader)
        assert isinstance(removed, (perennial.ReaderRemoved, perennial.ReaderAlreadyAbsent)), removed


def expected_workflow_end_cause(waited: object) -> object:  # SAFETY: `waited` is the wait outcome of a workflow run, of any outcome class; the function matches its outcome
    """The cause that a workflow run's end event carries for this wait outcome."""
    match waited:
        case perennial.Completed():
            return None
        case perennial.NotCompleted(perennial.EndJoinNotMet()):
            return perennial.WorkflowFailureCause.END_JOIN_NOT_MET
        case perennial.NotCompleted(reason):
            return reason.code
        case other if isinstance(other, perennial.Error):
            code = error_code_of(type(other))
            assert code is not None, f'declared error without a code: {other!r}'
            return perennial.DeclaredErrorCode(code=code)
        case _ as other:
            raise AssertionError(f'not an ended workflow outcome: {other!r}')


async def _check_feed_end(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, history_end: perennial.WorkflowRunEndedEvent
) -> None:
    feed_end = await feed_end_event(app, run)
    assert feed_end.end is history_end.end, (
        f'{run.id}: feed end {feed_end.end}, history end {history_end.end}'
    )
    assert feed_end.cause == history_end.cause, (
        f'{run.id}: feed end cause {feed_end.cause!r}, history end cause {history_end.cause!r}'
    )


GRAPH_STEP_END_STATES: Final = frozenset({
    perennial.StepStateCode.SUCCEEDED,
    perennial.StepStateCode.FAILED,
    perennial.StepStateCode.SKIPPED,
    perennial.StepStateCode.CANCELLED,
    perennial.StepStateCode.KEPT_RUNNING,
})
"""StepRecorded states that end a graph node step."""


async def check_graph_end_order(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> None:
    """graph_ends_after_nodes (promise G4): a graph run ends only after every node is terminal. The run end event
    time is at or after each node's step end in the history and each node task run's last attempt end. No node
    attempt begins after the run end."""
    events = await history(app, run)
    ends = [
        (at, event) for at, event in events
        if isinstance(event, perennial.WorkflowRunEndedEvent) and event.run_id == run.id
    ]
    assert len(ends) == 1, f'{run.id}: {len(ends)} end events'
    end_at = ends[0][0]
    step_events = [
        (at, event) for at, event in events
        if isinstance(event, perennial.StepRecordedEvent) and event.run_id == run.id
    ]
    for step in await steps(app, run):
        subject = f'{run.id} node {step.number} ({step.node})'
        assert not isinstance(step, perennial.StepOpen), f'{subject} is open at the run end: {step}'
        terminal_times = [
            at for at, event in step_events
            if event.step == step.number and event.state in GRAPH_STEP_END_STATES
        ]
        if terminal_times:
            assert max(terminal_times) <= end_at, (
                f'{subject} step ended at {max(terminal_times)}, after the run end at {end_at}'
            )
        match step:
            case perennial.StepKeptRunning():
                assert step.parent_ended_at <= end_at, (
                    f'{subject} released at {step.parent_ended_at}, after the run end at {end_at}'
                )
            case perennial.StepEnded():
                match step.kind:
                    case perennial.StepKind.TASK:
                        if isinstance(step.run, perennial.StepHasRun) and isinstance(step.run.run_id, perennial.TaskRunId):
                            facts = await attempts(app, perennial.TaskRunRef.of_id(step.run.run_id))
                            for attempt in facts:
                                began = getattr(attempt, 'began_at', None)
                                if isinstance(began, datetime):
                                    assert began <= end_at, (
                                        f'{subject} attempt {attempt.number} began at {began}, after the run end at {end_at}'
                                    )
                            if facts:
                                last = facts[-1]
                                assert isinstance(last, perennial.AttemptEnded), (
                                    f'{subject}: last attempt is not ended at the run end: {last}'
                                )
                                assert last.end.ended_at <= end_at, (
                                    f'{subject}: last attempt ended at {last.end.ended_at}, after the run end at {end_at}'
                                )
                    case _:
                        assert terminal_times, f'{subject}: no step end event in the history for ended step {step}'
            case perennial.StepSkipped():
                if step.kind is not perennial.StepKind.TASK:
                    assert terminal_times, f'{subject}: no skipped step event in the history for step {step}'
            case _:
                raise AssertionError(f'{subject}: unexpected step facts {step}')


async def check_workflow_end(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, end: perennial.RunEndKind, outcome: object) -> None:  # SAFETY: `outcome` is the outcome that the run must have ended with, of any class; the function compares its class and members
    """outcome_everywhere, for one workflow run: app.wait, app.state, the history end event and the feed end event
    agree. A graph run also checks its end order against its nodes."""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert waited == outcome, f'{run.id}: wait read {waited}, expected {outcome}'
    state = await app.state(run)
    assert isinstance(state, perennial.Found), state
    assert state.value.state == perennial.RunEnded(end=end), f'{run.id}: state {state.value.state}, expected {end}'
    event = await end_event(app, run)
    assert event.end is end, f'{run.id}: end event {event}, expected {end}'
    expected_cause = expected_workflow_end_cause(outcome)
    assert event.cause == expected_cause, (
        f'{run.id}: end event cause {event.cause!r}, expected {expected_cause!r} for {outcome!r}'
    )
    await _check_feed_end(app, run, event)
    if isinstance(run, perennial.GraphRunRef):
        await check_graph_end_order(app, run)


def check_attempt_sequence(facts: AttemptTuple, *, subject: str) -> None:
    """no_overlap, from the attempt facts the read gives: attempts are in increasing number order; every attempt
    began at or after it was claimed and ended at or after it began; every attempt after the first began at or
    after the attempt before it ended (README rule 5: a retry never starts while the earlier attempt runs). The attempt
    after one that was lost with its worker ran on another worker. A worker that lived on may run the next attempt; when
    the process was lost, `check_attempt_starts` checks that the next one ran in another process.

    The read names the attempt's end time (`ended_at`); it does not name the child process exit time. A worker-loss
    attempt ends by recovery after the process is gone, so its `ended_at` is later than the exit; the check uses
    that readable time."""
    if not facts:
        return
    previous_end: datetime | None = None
    previous_number: int | None = None
    previous_worker: perennial.WorkerId | None = None
    previous_lost_its_worker = False
    previous_released_at_drain = False
    for attempt in facts:
        number = attempt.number
        if previous_number is not None:
            assert number > previous_number or (number == previous_number and previous_released_at_drain), (
                f'{subject}: attempt {number} follows attempt {previous_number}'
            )
        previous_number = number
        claimed = attempt.claimed_at
        began = attempt.began_at
        match attempt:
            case perennial.AttemptEnded():
                ended = attempt.end.ended_at
            case perennial.AttemptReleasedAtDrain():
                ended = attempt.released_at
            case _:
                raise AssertionError(f'{subject}: attempt {number} is not ended: {attempt}')
        assert claimed <= ended, f'{subject}: attempt {number} ended at {ended}, before its claim at {claimed}'
        if began is not None:
            assert claimed <= began, f'{subject}: attempt {number} began at {began}, before its claim at {claimed}'
            assert began <= ended, f'{subject}: attempt {number} ended at {ended}, before it began at {began}'
        if previous_end is not None:
            assert claimed >= previous_end, (
                f'{subject}: attempt {number} claimed at {claimed}, before attempt {number - 1} ended at {previous_end}'
            )
            if began is not None:
                assert began >= previous_end, (
                    f'{subject}: attempt {number} began at {began}, before attempt {number - 1} ended at {previous_end}'
                )
            if previous_lost_its_worker:
                assert attempt.worker != previous_worker, (
                    f'{subject}: attempt {number} ran on worker {attempt.worker}, '
                    f'the worker of the lost attempt {number - 1} was not gone'
                )
        previous_end = ended
        previous_worker = attempt.worker
        previous_lost_its_worker = lost_with_its_worker(attempt)
        previous_released_at_drain = isinstance(attempt, perennial.AttemptReleasedAtDrain)


def check_lost_then_retried(
    facts: AttemptTuple, *, worker: perennial.WorkerId, subject: str, last_completed: bool = True
) -> int:
    """crash_traceable: every attempt that the kill ended reads ATTEMPT_LOST_WITH_WORKER, ended by recovery, on the
    killed worker; the last attempt is not a loss. It is AttemptCompleted when `last_completed` is true (the
    default), and a failure end otherwise. Gives the number of lost attempts. Also checks the attempt order and
    no_overlap facts."""
    assert facts, f'{subject}: no attempts'
    check_attempt_sequence(facts, subject=subject)
    lost = 0
    for attempt in facts[:-1]:
        assert isinstance(attempt, perennial.AttemptEnded), f'{subject}: an earlier attempt is not ended: {attempt}'
        end = attempt.end
        if isinstance(end, perennial.AttemptEndedByEngine) and end.code in LOSS_ATTEMPT_CODES:
            assert end.ended_by is perennial.EndedBy.RECOVERY, f'{subject}: loss not ended by recovery: {attempt}'
            assert attempt.worker == worker, f'{subject}: loss on {attempt.worker}, the killed worker is {worker}'
            lost += 1
    last = facts[-1]
    assert isinstance(last, perennial.AttemptEnded), f'{subject}: the last attempt is not ended: {last}'
    assert not (
        isinstance(last.end, perennial.AttemptEndedByEngine) and last.end.code in LOSS_ATTEMPT_CODES
    ), f'{subject}: the last attempt is a loss: {last}'
    if last_completed:
        assert isinstance(last.end, perennial.AttemptCompleted), f'{subject}: the last attempt did not complete: {last}'
    else:
        assert not isinstance(last.end, perennial.AttemptCompleted), (
            f'{subject}: the last attempt completed, expected a failure end: {last}'
        )
    return lost


NON_LOSS_WAKE_UP_ENDS: Final = frozenset({
    perennial.WakeUpEndCode.SUSPENDED,
    perennial.WakeUpEndCode.RE_ARMED,
    perennial.WakeUpEndCode.YIELDED,
    perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED,
    perennial.WakeUpEndCode.QUARANTINED_WORKFLOW_RUN,
    perennial.WakeUpEndCode.NEW_SEGMENT,
    perennial.WakeUpEndCode.WORKER_SHUTDOWN_DRAIN_BOUND,
})
"""Wake-up ends that are normal progress, not a fault or a loss."""

WAKE_UP_LOSS_CODES: Final = frozenset(
    code for code in perennial.WakeUpEndCode if code not in NON_LOSS_WAKE_UP_ENDS
)
"""The wake-up end codes that are loss or fault codes; a kill may end a wake-up only with the expected code."""


def _format_killed_workers(workers: AbstractSet[perennial.WorkerId]) -> str:
    names = sorted(str(w) for w in workers)
    if len(names) == 1:
        return f'the killed worker is {names[0]}'
    return f'the killed workers are {names}'


def check_lost_wake_ups_in_records(
    run_id: perennial.WorkflowRunId,
    events: HistoryEvents,
    workers: AbstractSet[perennial.WorkerId],
    *,
    expected_code: perennial.WakeUpEndCode = perennial.WakeUpEndCode.WORKER_LOST,
    attempts: Iterable[AttemptTuple] = (),
    require_loss: bool = True,
) -> int:
    """crash_traceable, for wake-ups against already-read history events and attempt tuples: every wake-up end that is
    a loss code equals `expected_code`, names one of `workers`, and has valid begin/end times; no other loss code is
    accepted. Gives the number of lost wake-ups."""
    expected_attempt_code = _attempt_code_for_wake_up(expected_code)
    killed_desc = _format_killed_workers(workers)
    lost_wake_ups = 0
    for event in events_of(events, perennial.WakeUpEndedEvent):
        if event.ended_how in WAKE_UP_LOSS_CODES:
            assert event.ended_how is expected_code, (
                f'{run_id}: wake-up ended {event.ended_how.value}, expected {expected_code.value}: {event}'
            )
            assert event.worker in workers, f'{run_id}: wake-up lost on {event.worker}, {killed_desc}'
            assert isinstance(event.began_at, datetime) and isinstance(event.ended_at, datetime), event
            assert event.began_at <= event.ended_at, f'{run_id}: wake-up ended before it began: {event}'
            lost_wake_ups += 1
    lost_attempts = 0
    for facts in attempts:
        for attempt in facts:
            if (
                isinstance(attempt, perennial.AttemptEnded)
                and isinstance(attempt.end, perennial.AttemptEndedByEngine)
                and attempt.end.code is expected_attempt_code
            ):
                assert attempt.worker in workers, f'{run_id}: attempt loss on {attempt.worker}, {killed_desc}'
                lost_attempts += 1
    if require_loss:
        assert lost_wake_ups + lost_attempts >= 1, (
            f'{run_id}: no lost attempt or wake-up with {expected_code.value} on killed workers {sorted(str(w) for w in workers)}'
        )
    return lost_wake_ups


async def check_lost_wake_ups_on(
    app: perennial.AsyncPerennial,
    run: perennial.AnyWorkflowRunRef,
    workers: AbstractSet[perennial.WorkerId],
    *,
    expected_code: perennial.WakeUpEndCode = perennial.WakeUpEndCode.WORKER_LOST,
    attempts: Iterable[AttemptTuple] = (),
    require_loss: bool = True,
) -> int:
    """crash_traceable, for wake-ups across a set of killed workers: every wake-up end that is a loss code equals
    `expected_code`, names one of `workers`, and has valid begin/end times; no other loss code is accepted. Gives the
    number of lost wake-ups.

    `attempts`: optional attempt fact tuples of `app.attempts`; a loss attempt with `expected_code`'s matching
    built-in code on one of `workers` counts as a lost attempt (for child-kill expectations pass the code as
    `expected_code`). By default the call requires at least one lost attempt or wake-up with that code: a kill that
    lost nothing must say so with `require_loss=False` (for example SIG-01, killed while every run was suspended)."""
    return check_lost_wake_ups_in_records(
        run.id,
        await history(app, run),
        workers,
        expected_code=expected_code,
        attempts=attempts,
        require_loss=require_loss,
    )


async def check_lost_wake_ups(
    app: perennial.AsyncPerennial,
    run: perennial.AnyWorkflowRunRef,
    worker: perennial.WorkerId,
    *,
    expected_code: perennial.WakeUpEndCode = perennial.WakeUpEndCode.WORKER_LOST,
    attempts: Iterable[AttemptTuple] = (),
    require_loss: bool = True,
) -> int:
    """crash_traceable, for wake-ups on one killed worker: delegates to `check_lost_wake_ups_on` with `{worker}`."""
    return await check_lost_wake_ups_on(
        app,
        run,
        frozenset((worker,)),
        expected_code=expected_code,
        attempts=attempts,
        require_loss=require_loss,
    )


def _attempt_code_for_wake_up(code: perennial.WakeUpEndCode) -> perennial.BuiltInCode | None:
    """The built-in attempt end code that matches a wake-up loss code, or None when no attempt code matches."""
    match code:
        case perennial.WakeUpEndCode.WORKER_LOST:
            return perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
        case perennial.WakeUpEndCode.NOT_HELD_BY_WORKER:
            return perennial.BuiltInCode.ATTEMPT_LOST_NOT_HELD_BY_WORKER
        case perennial.WakeUpEndCode.LOST_WITH_SHARED_CHILD_PROCESS:
            return perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS
        case perennial.WakeUpEndCode.CRASHED_ALONE_IN_FRESH_CHILD_PROCESS:
            return perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS
        case perennial.WakeUpEndCode.MEMORY_LIMIT_ALONE_IN_FRESH_CHILD_PROCESS:
            return perennial.BuiltInCode.ATTEMPT_PASSED_CHILD_MEMORY_LIMIT
        case perennial.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP:
            return perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP
        case perennial.WakeUpEndCode.BLOCKED_SHARED_EVENT_LOOP:
            return perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP
        case perennial.WakeUpEndCode.STUCK_CHILD_KILLED:
            return perennial.BuiltInCode.NEIGHBOUR_STUCK
        case perennial.WakeUpEndCode.LOST_IN_REUSED_CHILD_PROCESS:
            return perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED
        case (
            perennial.WakeUpEndCode.SUSPENDED
            | perennial.WakeUpEndCode.RE_ARMED
            | perennial.WakeUpEndCode.YIELDED
            | perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED
            | perennial.WakeUpEndCode.QUARANTINED_WORKFLOW_RUN
            | perennial.WakeUpEndCode.NEW_SEGMENT
            | perennial.WakeUpEndCode.WORKER_SHUTDOWN_DRAIN_BOUND
            | perennial.WakeUpEndCode.TIME_LIMIT_ALONE_IN_OWN_CODE
            | perennial.WakeUpEndCode.END_NOT_RECORDED
            | perennial.WakeUpEndCode.TIME_LIMIT_ON_SHARED_SEAT
            | perennial.WakeUpEndCode.TIME_LIMIT_IN_DATABASE_CALL
            | perennial.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT
            | perennial.WakeUpEndCode.SEAT_OCCUPANT_LEASE_EXPIRED
            | perennial.WakeUpEndCode.SEAT_DEFECT
            | perennial.WakeUpEndCode.DATABASE_CALL_FAILED
            | perennial.WakeUpEndCode.DATABASE_STATEMENT_REFUSED
            | perennial.WakeUpEndCode.RECORD_UNREADABLE
            | perennial.WakeUpEndCode.RESULT_REFUSED_BY_VALUE_CODEC
        ):
            return None


async def check_origin(app: perennial.AsyncPerennial, run: perennial.AnyRunRef, origin: object) -> None:  # SAFETY: `origin` is the origin that the run must have, of any origin class; the function compares it with the read
    """lineage: the origin of a task or workflow run (its state; the root origin is body-only and is checked through
    `check_recorded_origin` on the values that the run's own body recorded)."""
    state = await app.state(run)
    assert isinstance(state, perennial.Found), state
    assert state.value.origin == origin, f'{run.id}: origin {state.value.origin}, expected {origin}'


def check_recorded_origin(
    recorded: str, *, origin: object, root_origin: object, subject: str  # SAFETY: origin and root_origin are origins of any origin class; the function compares their text with the recorded text
) -> None:
    """lineage, for origins that a task body recorded: the recorded text ends with `origin|root_origin` of the run."""
    match recorded.rsplit(':', 1)[-1].split('|'):
        case [recorded_origin, recorded_root]:
            pass
        case _:
            raise AssertionError(f'{subject}: recorded origin {recorded!r} is not an origin|root_origin pair')
    assert recorded_origin == f'{origin!r}' and recorded_root == f'{root_origin!r}', (
        f'{subject}: recorded origin {recorded_origin}, root origin {recorded_root}; '
        f'expected {origin!r}, {root_origin!r}'
    )


async def check_end_reads(
    app: perennial.AsyncPerennial, run: perennial.AnyRunRef, end: perennial.RunEndKind, matches: Callable[[object], bool], *, subject: str
) -> WorkflowWaitOutcome | perennial.sets.TaskWaitOutcome[object, object]:
    """outcome_everywhere, for a run whose outcome carries a reason that has no equality (a refusal, an end join, a
    cancel cause): `app.wait` gives an outcome that `matches` accepts, `app.state` reads the end, and a workflow run's
    history end event reads the same end. Gives the waited outcome. A graph run also checks its end order against its
    nodes. (New beside `check_workflow_end`, which compares the outcome by equality.)"""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert matches(waited), f'{subject}: wait read {waited}'
    state = await app.state(run)
    assert isinstance(state, perennial.Found), f'{subject}: {state}'
    assert state.value.state == perennial.RunEnded(end=end), f'{subject}: state {state.value.state}, expected {end}'
    if isinstance(run, (perennial.DurableRunRef, perennial.GraphRunRef)):
        event = await end_event(app, run)
        assert event.end is end, f'{subject}: end event {event}, expected {end}'
        expected_cause = expected_workflow_end_cause(waited)
        assert event.cause == expected_cause, (
            f'{subject}: end event cause {event.cause!r}, expected {expected_cause!r} for {waited!r}'
        )
        await _check_feed_end(app, run, event)
        if isinstance(run, perennial.GraphRunRef):
            await check_graph_end_order(app, run)
    return waited


def check_effects_once_after_crash(
    url: str, expected: dict[str, set[str]], *, lost_by_label: Mapping[str, set[int]]
) -> int:
    """effects_once, for a run that an engine crash may have repeated: the ledger holds exactly the expected effects;
    a second apply is allowed only by the step that applied the key first (same operation key: the retry of the
    attempt that the crash ended). Each repeat must follow a lost attempt of its own key label `<effect>:<key>`, and
    the first apply must be in that lost attempt. Gives the number of repeats. (New beside `check_effects_once`, which
    allows no repeat.)"""
    applied: dict[str, set[str]] = {}
    first: dict[tuple[str, str], ledger.Effect] = {}
    for effect in ledger.effects(url):
        applied.setdefault(effect.effect, set()).add(effect.key)
        first[(effect.effect, effect.key)] = effect
    assert applied == {k: v for k, v in expected.items() if v}, f'effects: applied {applied}, expected {expected}'
    repeats = ledger.repeats(url)
    repeated_in_attempt: set[tuple[str, str, int]] = set()
    for repeat in repeats:
        original = first[(repeat.effect, repeat.key)]
        label = f'{repeat.effect}:{repeat.key}'
        lost = lost_by_label.get(label, set())
        assert repeat.operation_key == original.operation_key, f'{repeat.effect} {repeat.key} applied by another step: {repeat}'
        assert repeat.attempt > original.attempt, f'{repeat.effect} {repeat.key}: repeat of attempt {repeat.attempt} before {original.attempt}'
        assert repeat.attempt - 1 in lost, (
            f'{repeat.effect} {repeat.key}: repeat in attempt {repeat.attempt} does not follow a lost attempt of {label}; '
            f'lost attempts: {sorted(lost)}'
        )
        assert original.attempt == repeat.attempt - 1, (
            f'{repeat.effect} {repeat.key}: repeat in attempt {repeat.attempt}, first apply in attempt {original.attempt}'
        )
        seen = (repeat.effect, repeat.key, repeat.attempt)
        assert seen not in repeated_in_attempt, f'{repeat.effect} {repeat.key}: two repeats in attempt {repeat.attempt}'
        repeated_in_attempt.add(seen)
    return len(repeats)


def check_body_starts_after_crash(
    url: str,
    normal: dict[tuple[str, str], int],
    *,
    lost_by_label: Mapping[str, set[int]],
    may_start_fewer: frozenset[tuple[str, str]] = frozenset(),
    attemptless_bodies: frozenset[str] = frozenset(),
) -> int:
    """bodies_bounded, for a run that an engine crash may have repeated: each body started as often as the program
    gives, or once less for a key in `may_start_fewer` (a crash ended an attempt before its body ran, and the retry
    skipped the behaviour of attempt 1). A body key cannot start twice in one attempt. Each extra start must belong to
    a lost attempt of its own key label `<body>:<key>`, and a lost attempt that started its body must have the start
    of its retry. Gives the number of extra starts. (New beside `check_body_starts`, which allows no deviation.)

    `attemptless_bodies`: bodies whose starts carry no attempt number (a database step: its run again after a crash
    before its commit consumes no attempt). Each of their keys must start; the caller checks how often."""
    starts = ledger.body_starts(url)
    counted = Counter((start.body, start.key) for start in starts)
    assert set(counted) == set(normal), f'body starts: {dict(counted)}, expected keys {sorted(normal)}'
    extra = 0
    for key, count in normal.items():
        body, name = key
        if body in attemptless_bodies:
            continue
        label = f'{body}:{name}'
        lost = lost_by_label.get(label, set())
        starts_here = [start for start in starts if start.body == body and start.key == name]
        attempts = [start.attempt for start in starts_here]
        assert len(set(attempts)) == len(attempts), f'{label}: body started twice in one attempt: {starts_here}'
        lowest = count - 1 if key in may_start_fewer else count
        assert counted[key] >= lowest, f'{key}: {counted[key]} starts, at least {lowest} expected'
        if counted[key] > count:
            explained = [number for number in lost if number in attempts]
            assert counted[key] - count == len(explained), (
                f'{key}: {counted[key]} starts, {counted[key] - count} extra without a lost body attempt: '
                f'starts {starts_here}, lost attempts {sorted(lost)}'
            )
            extra += counted[key] - count
        for lost_number in sorted(lost):
            if lost_number in attempts:
                assert lost_number + 1 in attempts, (
                    f'{label}: attempt {lost_number} started its body and was lost, but attempt {lost_number + 1} '
                    f'has no body start: {starts_here}'
                )
    return extra

# --- Control scenarios (added for CTL-01, CTL-05)


async def check_workflow_not_completed(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, end: perennial.RunEndKind, reason_kind: type[perennial.Reason], code: object  # SAFETY: `code` is the end code that the reason must carry, a code of any catalog
) -> None:
    """outcome_everywhere, for a workflow run that ended with no output: `app.wait` reads `NotCompleted(reason)` with a
    reason of type `reason_kind` and the code `code`, `app.state` reads `RunEnded(end)`, and the one end event agrees.
    A graph run also checks its end order against its nodes."""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert isinstance(waited, perennial.NotCompleted), f'{run.id}: wait read {waited}, expected NotCompleted'
    reason = waited.reason
    assert isinstance(reason, reason_kind), f'{run.id}: reason {reason}, expected a {reason_kind.__name__}'
    assert reason.code == code, f'{run.id}: reason code {reason.code}, expected {code}'
    state = await app.state(run)
    assert isinstance(state, perennial.Found), state
    assert state.value.state == perennial.RunEnded(end=end), f'{run.id}: state {state.value.state}, expected {end}'
    event = await end_event(app, run)
    assert event.end is end, f'{run.id}: end event {event}, expected {end}'
    expected_cause = expected_workflow_end_cause(waited)
    assert event.cause == expected_cause, (
        f'{run.id}: end event cause {event.cause!r}, expected {expected_cause!r} for {waited!r}'
    )
    await _check_feed_end(app, run, event)
    if isinstance(run, perennial.GraphRunRef):
        await check_graph_end_order(app, run)


async def state_causes(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> list[perennial.StateChangeCause]:
    """The cause of every state change of a workflow run, in order."""
    return [e.cause for e in events_of(await history(app, run), perennial.WorkflowRunStateChangedEvent) if e.run_id == run.id]


async def step_was_completed(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, step: int | str, definition: AnyDefinition
) -> bool:
    """True when the step or node ended with a `Completed` outcome; False when it has another outcome or none."""
    # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry outcomes
    read = cast(
        'perennial.sets.DurableStepReadOutcome[perennial.StepState[object, object, object]]',
        await app.step(run, step, definition),  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry outcomes
    )
    assert isinstance(read, perennial.Found), f'{run.id} step {step}: {read}'
    return isinstance(read.value.outcome, perennial.Completed)


async def check_completed_iff_effect(
    app: perennial.AsyncPerennial, url: str, run: perennial.AnyWorkflowRunRef, step: int | str, definition: AnyDefinition, *, effect: str, key: str
) -> None:
    """history_matches_effects, for one task step: the step read `Completed` exactly when its effect is in the ledger.
    A completed step without its effect, or an effect of a step that did not complete, is a mismatch."""
    completed = await step_was_completed(app, run, step, definition)
    applied = any(e.effect == effect and e.key == key for e in ledger.effects(url))
    assert completed == applied, (
        f'{run.id} step {step}: completed={completed} but effect {effect}/{key} applied={applied}'
    )
