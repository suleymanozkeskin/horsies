# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Reads of every page of a run, and the invariant checks of the catalog (catalog.md section 4).

Each check reads public surfaces (the app's reads) and the ledger, and raises AssertionError naming the subject and
the difference. Expected values come from the scenario's own specification, never from the reads under test.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger

PAGE_SIZE: Final = 1_000
"""The largest page of a read (the API bound); a scenario's runs have far fewer events or steps."""

PAGE_BOUND: Final = 100
"""The most pages that one read follows: 100,000 items, far above any scenario; more is a defect of the read."""


async def history(app: horsies.AsyncHorsies, run: Any) -> list[tuple[datetime, Any]]:
    """Every event of a workflow run, in order."""
    events: list[tuple[datetime, Any]] = []
    after: horsies.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.history(run, page_size=PAGE_SIZE, after=after)
        assert isinstance(found, horsies.Found), f'history of {run.id}: {found}'
        events.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return events
    raise AssertionError(f'history of {run.id}: more than {PAGE_BOUND} pages')


async def steps(app: horsies.AsyncHorsies, run: Any) -> list[Any]:
    """Every step of a workflow run, in order (empty while a graph is not built)."""
    facts: list[Any] = []
    after: horsies.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.steps(run, page_size=PAGE_SIZE, after=after)
        if isinstance(found, horsies.NotRead) and isinstance(found.reason, horsies.GraphNotBuiltYet):
            return []
        assert isinstance(found, horsies.Found), f'steps of {run.id}: {found}'
        facts.extend(found.value.items)
        after = found.value.next_page
        if after is None:
            return facts
    raise AssertionError(f'steps of {run.id}: more than {PAGE_BOUND} pages')


async def attempts(app: horsies.AsyncHorsies, run: Any) -> tuple[Any, ...]:
    found = await app.attempts(run)
    assert isinstance(found, horsies.Found), f'attempts of {run.id}: {found}'
    return found.value


def events_of[E](events: list[tuple[datetime, Any]], kind: type[E]) -> list[E]:
    return [event for _, event in events if isinstance(event, kind)]


async def step_run_id(app: horsies.AsyncHorsies, run: Any, step: int | str, definition: Any) -> Any | None:
    """The run that a step or a node made, or None while it has made none."""
    found = await app.step(run, step, definition)
    if not isinstance(found, horsies.Found):
        return None
    facts = found.value.facts
    made = getattr(facts, 'run', None)
    if isinstance(made, horsies.StepHasRun):
        return made.run
    return None


# --- Invariants


def check_effects_once(url: str, expected: dict[str, set[str]]) -> None:
    """effects_once: the ledger holds exactly the expected effects, and no effect was applied a second time."""
    applied: dict[str, set[str]] = {}
    for effect in ledger.effects(url):
        applied.setdefault(effect.effect, set()).add(effect.key)
    assert applied == {k: v for k, v in expected.items() if v}, f'effects: applied {applied}, expected {expected}'
    repeats = ledger.repeats(url)
    assert repeats == [], f'effects applied a second time: {repeats}'


def check_body_starts(url: str, expected: dict[tuple[str, str], int]) -> None:
    """bodies_bounded: each body started exactly as often as the faults and the retry policies give."""
    counted = Counter((start.body, start.key) for start in ledger.body_starts(url))
    assert dict(counted) == expected, f'body starts: {dict(counted)}, expected {expected}'


def check_tokens_grow(url: str, body: str) -> None:
    """no_overlap: the fencing tokens of the starts of one key strictly grow, attempt by attempt."""
    by_key: dict[str, list[ledger.BodyStart]] = {}
    for start in ledger.body_starts(url, body):
        by_key.setdefault(start.key, []).append(start)
    for key, starts in by_key.items():
        tokens = [s.fencing_token for s in sorted(starts, key=lambda s: s.attempt)]
        assert tokens == sorted(set(tokens)), f'{body} {key}: fencing tokens {tokens} do not strictly grow'


async def check_no_stuck_run(app: horsies.AsyncHorsies) -> None:
    """no_stuck_run: no task run is claimed or running, and no workflow run is open."""
    live = await app.ops.list_runs(horsies.RunFilter.live_task_runs(), page_size=PAGE_SIZE)
    assert isinstance(live, horsies.Found), live
    assert live.value.items == (), f'task runs still claimed or running: {live.value.items}'
    for code in (
        horsies.WorkflowRunStateCode.ACTIVE, horsies.WorkflowRunStateCode.ENDING, horsies.WorkflowRunStateCode.PAUSED,
        horsies.WorkflowRunStateCode.QUARANTINED,
    ):
        found = await app.ops.list_runs(horsies.RunFilter.workflow_runs(state=code), page_size=PAGE_SIZE)
        assert isinstance(found, horsies.Found), found
        assert found.value.items == (), f'workflow runs still {code.value}: {found.value.items}'
    waiting = await app.ops.list_runs(
        horsies.RunFilter.task_runs(state=horsies.TaskRunStateCode.WAITING), page_size=PAGE_SIZE
    )
    assert isinstance(waiting, horsies.Found), waiting
    assert waiting.value.items == (), f'task runs still waiting: {waiting.value.items}'


async def draining_children(app: horsies.AsyncHorsies) -> list[horsies.ChildProcessFacts]:
    """The child processes that the live workers report DRAINING (they take no new work) and that hold occupants."""
    health = await app.ops.health()
    assert isinstance(health, horsies.Found), health
    return [
        child
        for worker in health.value.workers
        if isinstance(worker, horsies.WorkerFacts) and worker.state is horsies.WorkerStateCode.LIVE
        for child in worker.child_processes
        if child.state == 'DRAINING' and child.occupants > 0
    ]


async def check_signals_once(app: horsies.AsyncHorsies, run: Any, expected: list[horsies.SignalDelivery]) -> None:
    """signals_once: the accepted signals of a run, in order, each consumed exactly once."""
    events = await history(app, run)
    accepted = [e.delivery for e in events_of(events, horsies.SignalAcceptedEvent)]
    consumed = events_of(events, horsies.SignalConsumedEvent)
    left = events_of(events, horsies.SignalNotConsumedAtEndEvent)
    assert accepted == expected, f'{run.id}: accepted {accepted}, expected {expected}'
    assert len(consumed) + len(left) == len(accepted), f'{run.id}: {len(consumed)} consumed + {len(left)} left of {accepted}'
    assert len({e.step for e in consumed}) == len(consumed), f'{run.id}: one step consumed two signals: {consumed}'


async def end_event(app: horsies.AsyncHorsies, run: Any) -> Any:
    ends = events_of(await history(app, run), horsies.WorkflowRunEndedEvent)
    assert len(ends) == 1, f'{run.id}: {len(ends)} end events'
    return ends[0]


async def check_workflow_end(app: horsies.AsyncHorsies, run: Any, end: horsies.RunEndKind, outcome: object) -> None:
    """outcome_everywhere, for one workflow run: app.wait, app.state and the history end event agree."""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert waited == outcome, f'{run.id}: wait read {waited}, expected {outcome}'
    state = await app.state(run)
    assert isinstance(state, horsies.Found), state
    assert state.value.state == horsies.RunEnded(end=end), f'{run.id}: state {state.value.state}, expected {end}'
    event = await end_event(app, run)
    assert event.end is end, f'{run.id}: end event {event}, expected {end}'


def check_lost_then_retried(facts: tuple[Any, ...], *, worker: horsies.WorkerId, subject: str) -> int:
    """crash_traceable: every attempt that the kill ended reads ATTEMPT_LOST_WITH_WORKER, ended by recovery, on the
    killed worker; the last attempt is not a loss. Gives the number of lost attempts."""
    lost = 0
    for attempt in facts[:-1]:
        assert isinstance(attempt, horsies.AttemptEnded), f'{subject}: an earlier attempt is not ended: {attempt}'
        end = attempt.end
        if isinstance(end, horsies.AttemptEndedByHorsies) and end.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER:
            assert end.ended_by is horsies.EndedBy.RECOVERY, f'{subject}: loss not ended by recovery: {attempt}'
            assert attempt.worker == worker, f'{subject}: loss on {attempt.worker}, the killed worker is {worker}'
            lost += 1
    last = facts[-1]
    assert isinstance(last, horsies.AttemptEnded), f'{subject}: the last attempt is not ended: {last}'
    assert not (
        isinstance(last.end, horsies.AttemptEndedByHorsies) and last.end.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
    ), f'{subject}: the last attempt is a loss: {last}'
    return lost


async def check_lost_wake_ups(app: horsies.AsyncHorsies, run: Any, worker: horsies.WorkerId) -> None:
    """crash_traceable, for wake-ups: a wake-up that the kill ended reads WORKER_LOST on the killed worker; no other
    wake-up end is a loss."""
    for event in events_of(await history(app, run), horsies.WakeUpEndedEvent):
        if event.ended_how is horsies.WakeUpEndCode.WORKER_LOST:
            assert event.worker == worker, f'{run.id}: wake-up lost on {event.worker}, the killed worker is {worker}'


async def check_origin(app: horsies.AsyncHorsies, run: Any, origin: object) -> None:
    """lineage: the origin of a workflow run (its state; the root origin is read inside the run's own code)."""
    state = await app.state(run)
    assert isinstance(state, horsies.Found), state
    assert state.value.origin == origin, f'{run.id}: origin {state.value.origin}, expected {origin}'


async def check_end_reads(
    app: horsies.AsyncHorsies, run: Any, end: horsies.RunEndKind, matches: Callable[[Any], bool], *, subject: str
) -> Any:
    """outcome_everywhere, for a run whose outcome carries a reason that has no equality (a refusal, an end join, a
    cancel cause): `app.wait` gives an outcome that `matches` accepts, `app.state` reads the end, and a workflow run's
    history end event reads the same end. Gives the waited outcome. (New beside `check_workflow_end`, which compares
    the outcome by equality.)"""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert matches(waited), f'{subject}: wait read {waited}'
    state = await app.state(run)
    assert isinstance(state, horsies.Found), f'{subject}: {state}'
    assert state.value.state == horsies.RunEnded(end=end), f'{subject}: state {state.value.state}, expected {end}'
    if isinstance(run, (horsies.DurableRunRef, horsies.GraphRunRef)):
        event = await end_event(app, run)
        assert event.end is end, f'{subject}: end event {event}, expected {end}'
    return waited


def check_effects_once_after_crash(url: str, expected: dict[str, set[str]], *, max_repeats: int) -> int:
    """effects_once, for a run that an engine crash may have repeated: the ledger holds exactly the expected effects;
    a second apply is allowed only by the step that applied the key first (same operation key: the retry of the
    attempt that the crash ended), and at most `max_repeats` in all. Gives the number of repeats. (New beside
    `check_effects_once`, which allows no repeat.)"""
    applied: dict[str, set[str]] = {}
    first: dict[tuple[str, str], ledger.Effect] = {}
    for effect in ledger.effects(url):
        applied.setdefault(effect.effect, set()).add(effect.key)
        first[(effect.effect, effect.key)] = effect
    assert applied == {k: v for k, v in expected.items() if v}, f'effects: applied {applied}, expected {expected}'
    repeats = ledger.repeats(url)
    for repeat in repeats:
        original = first[(repeat.effect, repeat.key)]
        assert repeat.operation_key == original.operation_key, f'{repeat.effect} {repeat.key} applied by another step: {repeat}'
        assert repeat.attempt > original.attempt, f'{repeat.effect} {repeat.key}: repeat of attempt {repeat.attempt} before {original.attempt}'
    assert len(repeats) <= max_repeats, f'{len(repeats)} repeated effects, at most {max_repeats} allowed: {repeats}'
    return len(repeats)


def check_body_starts_after_crash(
    url: str, normal: dict[tuple[str, str], int], *, max_extra: int, may_start_fewer: frozenset[tuple[str, str]] = frozenset()
) -> int:
    """bodies_bounded, for a run that an engine crash may have repeated: each body started as often as the program
    gives, or once less for a key in `may_start_fewer` (a crash ended an attempt before its body ran, and the retry
    skipped the behaviour of attempt 1), and at most `max_extra` more times in all (the attempt that the crash ended
    and its retry). Gives the number of extra starts. (New beside `check_body_starts`, which allows no deviation.)"""
    counted = Counter((start.body, start.key) for start in ledger.body_starts(url))
    assert set(counted) == set(normal), f'body starts: {dict(counted)}, expected keys {sorted(normal)}'
    extra = 0
    for key, count in normal.items():
        lowest = count - 1 if key in may_start_fewer else count
        assert counted[key] >= lowest, f'{key}: {counted[key]} starts, at least {lowest} expected'
        extra += max(0, counted[key] - count)
    assert extra <= max_extra, f'{extra} extra body starts, at most {max_extra} allowed: {dict(counted)}'
    return extra

# --- Control scenarios (added for CTL-01, CTL-05)


async def check_workflow_not_completed(
    app: horsies.AsyncHorsies, run: Any, end: horsies.RunEndKind, reason_kind: type, code: object
) -> None:
    """outcome_everywhere, for a workflow run that ended with no output: `app.wait` reads `NotCompleted(reason)` with a
    reason of type `reason_kind` and the code `code`, `app.state` reads `RunEnded(end)`, and the one end event agrees."""
    waited = await app.wait(run, max_wait=timedelta(0))
    assert isinstance(waited, horsies.NotCompleted), f'{run.id}: wait read {waited}, expected NotCompleted'
    reason = waited.reason
    assert isinstance(reason, reason_kind), f'{run.id}: reason {reason}, expected a {reason_kind.__name__}'
    assert reason.code == code, f'{run.id}: reason code {reason.code}, expected {code}'
    state = await app.state(run)
    assert isinstance(state, horsies.Found), state
    assert state.value.state == horsies.RunEnded(end=end), f'{run.id}: state {state.value.state}, expected {end}'
    event = await end_event(app, run)
    assert event.end is end, f'{run.id}: end event {event}, expected {end}'


async def state_causes(app: horsies.AsyncHorsies, run: Any) -> list[horsies.StateChangeCause]:
    """The cause of every state change of a workflow run, in order."""
    return [e.cause for e in events_of(await history(app, run), horsies.WorkflowRunStateChangedEvent) if e.run == run.id]


async def step_was_completed(app: horsies.AsyncHorsies, run: Any, step: int | str, definition: Any) -> bool:
    """True when the step or node ended with a `Completed` outcome; False when it has another outcome or none."""
    found = await app.step(run, step, definition)
    assert isinstance(found, horsies.Found), f'{run.id} step {step}: {found}'
    return isinstance(found.value.outcome, horsies.Completed)


async def check_completed_iff_effect(
    app: horsies.AsyncHorsies, url: str, run: Any, step: int | str, definition: Any, *, effect: str, key: str
) -> None:
    """history_matches_effects, for one task step: the step read `Completed` exactly when its effect is in the ledger.
    A completed step without its effect, or an effect of a step that did not complete, is a mismatch."""
    completed = await step_was_completed(app, run, step, definition)
    applied = any(e.effect == effect and e.key == key for e in ledger.effects(url))
    assert completed == applied, (
        f'{run.id} step {step}: completed={completed} but effect {effect}/{key} applied={applied}'
    )
