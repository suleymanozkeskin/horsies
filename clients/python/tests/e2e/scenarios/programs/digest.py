# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-09: nightly digest, runs that runs make and never wait for.

Durable `nightly_digest` sends the task `send_email` three times (not waited), starts the graph `rollup` once under the
key `rollup-<day>` (not waited), runs the step `mark_sent` (it stands at the gate `digest`, and it is retried when a loss ends its attempt;
a retry policy on an inline step is ignored by the Python client today, see the report), and returns. The node `aggregate` of `rollup` is a task body that sends the task
`archive_task` and starts the durable function `cleanup` through `attempt.app`, and then waits for the archive through
an app that it holds: a wait inside a task is refused, and the attempt ends with the unhandled exception.

`program(mode)` builds the definitions on one seat mode (a `def` body on a thread seat); `app_<mode>` is the worker
app (locator `tests.e2e.scenarios.programs.digest:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_e import GATED_TIMEOUT, effect_core, sync_task
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)
from tests import environment

DIGEST_GATE: Final = 'digest'
EMAIL3_GATE: Final = 'email3'
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 4
WAIT_PROBE: Final = timedelta(seconds=1)
"""The wait that the defective body tries: refused at once, so its length never matters."""
EMAILS: Final = 3


@dataclass(frozen=True)
class DigestIn:
    day: str


@dataclass(frozen=True)
class Digested:
    day: str


@dataclass(frozen=True)
class EmailIn:
    day: str
    number: int


@dataclass(frozen=True)
class Emailed:
    day: str
    number: int


@dataclass(frozen=True)
class DayRef:
    day: str


@dataclass(frozen=True)
class Archived:
    day: str


@dataclass(frozen=True)
class CleanedUp:
    day: str


@dataclass(frozen=True)
class Marked:
    day: str


@dataclass(frozen=True)
class RolledUp:
    day: str


def email_key(value: EmailIn) -> str:
    return f'{value.day}:{value.number}'


def rollup_key(day: str) -> str:
    return f'rollup-{day}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    nightly_digest: perennial.DurableFunction[DigestIn, Digested, Any]
    rollup: perennial.Graph[DayRef, RolledUp]
    cleanup: perennial.DurableFunction[DayRef, CleanedUp, Any]
    send_email: Any
    archive_task: Any
    aggregate_task: Any
    mark_sent: Any


def _record_origin(attempt: perennial.Attempt | perennial.AsyncAttempt, effect: str, day: str) -> list[tuple[str, str]]:
    """The origin and the root origin of the attempt, as the ledger keys of the effect `effect_origin`."""
    return [(f'{effect}_origin', f'{day}|{attempt.origin!r}'), (f'{effect}_root_origin', f'{day}|{attempt.root_origin!r}')]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    if mode.blocking:

        @perennial.task('cmp09_send_email', execution=execution, timeout=GATED_TIMEOUT)
        def send_email(attempt: perennial.Attempt, value: EmailIn) -> perennial.TaskResult[Emailed]:
            facts = facts_of(attempt)
            key = email_key(value)
            ledger.record_start('email', key, facts)
            if value.day == 'email3_held':
                closed = ledger.wait_gate(EMAIL3_GATE)
                if closed is not None:
                    raise RuntimeError(f'email {key}: gate {closed.gate} did not open')
                stop = 'stop' if isinstance(attempt.stop_request(), perennial.StopRequested) else 'none'
                ledger.apply_effect('email3_stop', f'{value.day}|{stop}', facts)
            ledger.apply_effect('email', key, facts)
            return perennial.Ok(Emailed(day=value.day, number=value.number))

    else:

        @perennial.task('cmp09_send_email', execution=execution, timeout=GATED_TIMEOUT)
        async def send_email(attempt: perennial.AsyncAttempt, value: EmailIn) -> perennial.TaskResult[Emailed]:
            facts = facts_of(attempt)
            key = email_key(value)
            await ledger.record_start_async('email', key, facts)
            if value.day == 'email3_held':
                closed = await ledger.wait_gate_async(EMAIL3_GATE)
                if closed is not None:
                    raise RuntimeError(f'email {key}: gate {closed.gate} did not open')
                stop = 'stop' if isinstance(attempt.stop_request(), perennial.StopRequested) else 'none'
                await ledger.apply_effect_async('email3_stop', f'{value.day}|{stop}', facts)
            await ledger.apply_effect_async('email', key, facts)
            return perennial.Ok(Emailed(day=value.day, number=value.number))
    cleanup_step = sync_task(
        'cmp09_cleanup_step', mode, effect_core('cleanup', lambda v: v.day, lambda v: CleanedUp(day=v.day)),
        input_type=DayRef, ok_type=CleanedUp,
    )
    mark_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    mark_sent = sync_task(
        'cmp09_mark_sent', mode,
        effect_core('mark_sent', lambda v: v.day, lambda v: Marked(day=v.day), gate=DIGEST_GATE),
        input_type=DayRef, ok_type=Marked, retry=mark_retry, timeout=GATED_TIMEOUT,
    )
    definitions_holder: list[perennial.Definitions] = []

    def _outer_app() -> perennial.Perennial:
        """An app that the body keeps: a full app of the same definitions on the scenario database."""
        created = perennial.Perennial.create(
            definitions_holder[0], database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE))
        )
        assert isinstance(created, perennial.Ok), created
        return created.value

    def _outer_async_app() -> perennial.AsyncPerennial:
        created = perennial.AsyncPerennial.create(
            definitions_holder[0], database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE))
        )
        assert isinstance(created, perennial.Ok), created
        return created.value

    if mode.blocking:

        @perennial.task('cmp09_archive', execution=execution, timeout=BODY_TIMEOUT)
        def archive_task(attempt: perennial.Attempt, value: DayRef) -> perennial.TaskResult[Archived]:
            facts = facts_of(attempt)
            ledger.record_start('archive', value.day, facts, task_run_id=attempt.run_id.to_text())
            for effect, key in _record_origin(attempt, 'archive', value.day):
                ledger.apply_effect(effect, key, facts)
            ledger.apply_effect('archive', value.day, facts)
            return perennial.Ok(Archived(day=value.day))

        @perennial.task('cmp09_aggregate', execution=execution, timeout=BODY_TIMEOUT)
        def aggregate_task(attempt: perennial.Attempt, value: DayRef) -> perennial.TaskResult[RolledUp]:
            ledger.record_start('aggregate', value.day, facts_of(attempt))
            for effect, key in _record_origin(attempt, 'aggregate', value.day):
                ledger.apply_effect(effect, key, facts_of(attempt))
            sent = attempt.app.send(archive_task, DayRef(day=value.day))
            assert isinstance(sent, perennial.Sent), sent
            started = attempt.app.start(cleanup, DayRef(day=value.day))
            assert isinstance(started, perennial.Started), started
            kept = _outer_app()
            kept.wait(sent.run, max_wait=WAIT_PROBE)  # the defect: a wait inside a task
            return perennial.Ok(RolledUp(day=value.day))

    else:

        @perennial.task('cmp09_archive', execution=execution, timeout=BODY_TIMEOUT)
        async def archive_task(attempt: perennial.AsyncAttempt, value: DayRef) -> perennial.TaskResult[Archived]:
            facts = facts_of(attempt)
            await ledger.record_start_async('archive', value.day, facts, task_run_id=attempt.run_id.to_text())
            for effect, key in _record_origin(attempt, 'archive', value.day):
                await ledger.apply_effect_async(effect, key, facts)
            await ledger.apply_effect_async('archive', value.day, facts)
            return perennial.Ok(Archived(day=value.day))

        @perennial.task('cmp09_aggregate', execution=execution, timeout=BODY_TIMEOUT)
        async def aggregate_task(attempt: perennial.AsyncAttempt, value: DayRef) -> perennial.TaskResult[RolledUp]:
            await ledger.record_start_async('aggregate', value.day, facts_of(attempt))
            for effect, key in _record_origin(attempt, 'aggregate', value.day):
                await ledger.apply_effect_async(effect, key, facts_of(attempt))
            sent = await attempt.app.send(archive_task, DayRef(day=value.day))
            assert isinstance(sent, perennial.Sent), sent
            started = await attempt.app.start(cleanup, DayRef(day=value.day))
            assert isinstance(started, perennial.Started), started
            kept = _outer_async_app()
            await kept.wait(sent.run, max_wait=WAIT_PROBE)  # the defect: a wait inside a task
            return perennial.Ok(RolledUp(day=value.day))

    @perennial.graph(
        'cmp09_rollup', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=(DayRef(day='check'),)
    )
    def rollup(g: perennial.GraphBuilder, value: DayRef) -> perennial.GraphEnd[RolledUp]:
        aggregate = g.task('aggregate', aggregate_task, value)
        return g.end(output=aggregate, completes_when=perennial.AllOf(aggregate))

    if mode.blocking:

        @perennial.durable_function('cmp09_cleanup', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def cleanup(ctx: perennial.WorkflowContext, value: DayRef) -> perennial.WorkflowResult[CleanedUp]:
            match ctx.run_step(cleanup_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function('cmp09_nightly_digest', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def nightly_digest(ctx: perennial.WorkflowContext, value: DigestIn) -> perennial.WorkflowResult[Digested]:
            ctx.send(send_email, EmailIn(day=value.day, number=1))
            ctx.send(send_email, EmailIn(day=value.day, number=2))
            ctx.send(send_email, EmailIn(day=value.day, number=3))
            ctx.start_keyed(rollup, DayRef(day=value.day), key=perennial.Once.forever(rollup_key(value.day)))
            match ctx.run_step(mark_sent, DayRef(day=value.day)):
                case perennial.Completed():
                    return perennial.Ok(Digested(day=value.day))
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.durable_function('cmp09_cleanup', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def cleanup(ctx: perennial.AsyncWorkflowContext, value: DayRef) -> perennial.WorkflowResult[CleanedUp]:
            match await ctx.run_step(cleanup_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function('cmp09_nightly_digest', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def nightly_digest(ctx: perennial.AsyncWorkflowContext, value: DigestIn) -> perennial.WorkflowResult[Digested]:
            await ctx.send(send_email, EmailIn(day=value.day, number=1))
            await ctx.send(send_email, EmailIn(day=value.day, number=2))
            await ctx.send(send_email, EmailIn(day=value.day, number=3))
            await ctx.start_keyed(rollup, DayRef(day=value.day), key=perennial.Once.forever(rollup_key(value.day)))
            match await ctx.run_step(mark_sent, DayRef(day=value.day)):
                case perennial.Completed():
                    return perennial.Ok(Digested(day=value.day))
                case perennial.NotCompleted() as failure:
                    return failure

    definitions = perennial.Definitions(
        tasks=(send_email, cleanup_step, mark_sent, archive_task, aggregate_task),
        workflows=(nightly_digest, rollup, cleanup),
    )
    definitions_holder.append(definitions)
    return Program(
        mode=mode, definitions=definitions, nightly_digest=nightly_digest, rollup=rollup, cleanup=cleanup,
        send_email=send_email, archive_task=archive_task, aggregate_task=aggregate_task, mark_sent=mark_sent,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'cmp09-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
