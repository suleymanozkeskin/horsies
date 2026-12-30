"""The app of the upgrade test. Both builds run it, so it uses only what 0.9.0 has.

`perennial worker upgrade_app:app` serves it. As a program it does one thing and prints one JSON value:

    start <kind> <value> ...     start or send, and give the id of each run
    wait <kind> <id> ...         the end of each run, as text
    read <kind> <id> ...         what the client reads of each run, as text
    signal <id>                  send `Go` to a run of `waits`
    probe                        one send: `SENT`, or the code of the refusal
    send-until-refused           a send each half second, a line for each answer, until one is refused

With `UPGRADE_HOLD=1` a body of `nap` never ends, so that a kill finds it open.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
import psycopg

BODY_TIMEOUT: Final = timedelta(seconds=100)
DEADLINE: Final = timedelta(minutes=30)
END_BOUND: Final = timedelta(seconds=90)
SLEEP: Final = timedelta(seconds=45)
"""Longer than the stop, the migration and the start of the new worker, so the new build wakes this run up."""
LOSS: Final = (perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, *perennial.PROCESS_LOSS_CODES)


@perennial.signal('upgrade_go', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(perennial.Signal):
    number: int


async def _nap(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    async with await psycopg.AsyncConnection.connect(os.environ['UPGRADE_DATABASE_URL'], autocommit=True) as connection:
        await connection.execute('INSERT INTO public.upgrade_bodies (value, attempt) VALUES (%s, %s)', (value, attempt.number))
    if os.environ.get('UPGRADE_HOLD') == '1':
        await asyncio.sleep(BODY_TIMEOUT.total_seconds() - 5)
    return perennial.Ok(value + attempt.number)


@perennial.task('upgrade_double', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
async def double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@perennial.task(
    'upgrade_nap_retried', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT,
    retry=perennial.Retry.fixed(max_attempts=3, delay=timedelta(seconds=1), on=LOSS),
)
async def nap_retried(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    return await _nap(attempt, value)


@perennial.task('upgrade_nap_once', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
async def nap_once(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    return await _nap(attempt, value)


@perennial.durable_function('upgrade_steps', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE)
async def steps(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    match await ctx.run_step(double, value):
        case perennial.Completed(value=doubled):
            pass
        case perennial.NotCompleted() as failure:
            return failure
    match await ctx.run_inline_step(double, doubled):
        case perennial.Completed(value=total):
            return perennial.Ok(total)
        case perennial.NotCompleted() as failure:
            return failure


@perennial.durable_function('upgrade_inline', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE)
async def inline_retried(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[str]:
    return perennial.Ok(_said(await ctx.run_inline_step(nap_retried, value)))


@perennial.durable_function('upgrade_inline_once', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE)
async def inline_once(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[str]:
    return perennial.Ok(_said(await ctx.run_inline_step(nap_once, value)))


def _said(outcome: Any) -> str:
    match outcome:
        case perennial.Completed(value=value):
            return f'COMPLETED {value}'
        case perennial.NotCompleted(perennial.BuiltInFailure() as failure):
            return str(failure.code.value)
        case other:
            return repr(other)


@perennial.durable_function('upgrade_waits', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE, signals=(Go,))
async def waits(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    match await ctx.wait(Go.arrival(match_key=str(value)), until=DEADLINE / 2):
        case perennial.SignalReceived(signal=go):
            return perennial.Ok(value + go.number)
        case perennial.TimeReached():
            raise RuntimeError('no signal came')


@perennial.durable_function('upgrade_sleeps', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE)
async def sleeps(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    await ctx.sleep(SLEEP)
    return perennial.Ok(value)


@perennial.graph('upgrade_pair', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE, check_inputs=(1,))
def pair(g: perennial.GraphBuilder, value: int) -> perennial.GraphEnd[int]:
    first = g.task('first', double, value)
    second = g.task('second', double, first.output)
    return g.end(output=second, completes_when=perennial.AllOf(second))


FLOWS: Final[dict[str, Any]] = {
    'steps': steps, 'inline': inline_retried, 'inline_once': inline_once, 'waits': waits, 'sleeps': sleeps, 'pair': pair,
}
DEFINITIONS: Final = perennial.Definitions(tasks=(double, nap_retried, nap_once), workflows=tuple(FLOWS.values()))


def create_app(worker: perennial.Worker | None) -> perennial.AsyncPerennial:
    match perennial.AsyncPerennial.create(DEFINITIONS, database=perennial.Database(url=os.environ['UPGRADE_DATABASE_URL']), worker=worker):
        case perennial.Ok(value=created):
            return created
        case perennial.Err(error=error):
            raise SystemExit(str(error))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name != 'app':
        raise AttributeError(name)
    seconds = timedelta(seconds=1)
    return create_app(perennial.Worker(
        os.environ['UPGRADE_WORKER_NAME'],
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=20, max_drain_time=5 * seconds),
        # Short, so that a killed worker is declared dead after seconds. No rule of the upgrade depends on them.
        claim_lease=3 * seconds, beat_interval=seconds, self_stop_after=3 * seconds, liveness_margin=seconds, shutdown_wait_limit=10 * seconds,
    ))


def _run_of(kind: str, text: str) -> Any:
    parsed = perennial.TaskRunId.parse(text) if kind == 'double' else perennial.WorkflowRunId.parse(text)
    if not isinstance(parsed, perennial.Ok):
        raise SystemExit(f'{kind} {text}: {parsed}')
    return double.ref(parsed.value) if kind == 'double' else FLOWS[kind].ref(parsed.value)


async def _start(app: perennial.AsyncPerennial, kind: str, value: int) -> str:
    answer = await app.send(double, value) if kind == 'double' else await app.start(FLOWS[kind], value)
    match answer:
        case perennial.Sent(run=run) | perennial.Started(run=run):
            return str(run.id)
        case other:
            raise SystemExit(f'{kind} {value}: {other!r}')


async def _probe(app: perennial.AsyncPerennial) -> str:
    match await app.send(double, 0):
        case perennial.Sent():
            return 'SENT'
        case perennial.NotSent(reason=perennial.DeployError(code=code)):
            return str(code.value)
        case other:
            return repr(other)


async def _command(words: list[str]) -> Any:
    async with create_app(None) as app:
        match words:
            case ['start', *pairs]:
                return [await _start(app, kind, int(value)) for kind, value in zip(pairs[::2], pairs[1::2], strict=True)]
            case ['wait', *pairs]:
                runs = [_run_of(kind, text) for kind, text in zip(pairs[::2], pairs[1::2], strict=True)]
                return [repr(end) for end in await asyncio.gather(*(app.wait(run, max_wait=END_BOUND) for run in runs))]
            case ['read', *pairs]:
                return [repr(await app.state(_run_of(kind, text))) for kind, text in zip(pairs[::2], pairs[1::2], strict=True)]
            case ['signal', text, value]:
                return repr(await app.signal(_run_of('waits', text), Go(number=1000), match_key=value))
            case ['probe']:
                return await _probe(app)
            case ['send-until-refused']:
                while (said := await _probe(app)) == 'SENT':
                    print(said, flush=True)
                    await asyncio.sleep(0.5)
                return said
            case _:
                raise SystemExit(__doc__)


if __name__ == '__main__':
    print(json.dumps(asyncio.run(_command(sys.argv[1:]))), flush=True)
