"""The app of the test with two releases. Both releases run it, so it uses only what 0.9.0 has, and gives the
deadline of a workflow in the form of the release that runs it.

`perennial worker small_app:app` serves it. As a program it does one thing and prints one JSON value:

    work                     run a task, a durable run and a graph to their ends: `[[<kind>, <id>, <end>], ...]`
    read <kind> <id> ...     what the client reads of each run, as text
    send                     one send, as text
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import timedelta
from typing import Any, Final

import perennial

BODY_TIMEOUT: Final = timedelta(seconds=30)
_DEADLINE_LENGTH: Final = timedelta(minutes=5)
# SAFETY: 0.9.0 takes the length itself; a later release takes a `RunDeadline`, which 0.9.0 does not have.
DEADLINE: Final[Any] = perennial.RunDeadline.after(_DEADLINE_LENGTH) if hasattr(perennial, 'RunDeadline') else _DEADLINE_LENGTH
END_BOUND: Final = timedelta(seconds=60)


@perennial.task('two_releases_double', execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT)
async def double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@perennial.durable_function('two_releases_steps', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE)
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


@perennial.graph('two_releases_pair', version=1, execution=perennial.Execution.SHARED, deadline=DEADLINE, check_inputs=(1,))
def pair(g: perennial.GraphBuilder, value: int) -> perennial.GraphEnd[int]:
    first = g.task('first', double, value)
    second = g.task('second', double, value, waits_for=perennial.AllOf(first))
    return g.end(output=second, completes_when=perennial.AllOf(second))


DEFINITIONS: Final = perennial.Definitions(tasks=(double,), workflows=(steps, pair))


def create_app(worker: perennial.Worker | None) -> perennial.AsyncPerennial:
    database = perennial.Database(url=os.environ['TWO_RELEASES_DATABASE_URL'])
    match perennial.AsyncPerennial.create(DEFINITIONS, database=database, worker=worker):
        case perennial.Ok(value=created):
            return created
        case perennial.Err(error=error):
            raise SystemExit(str(error))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name != 'app':
        raise AttributeError(name)
    seats = perennial.SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=5))
    return create_app(perennial.Worker('two-releases', shared_async=seats, workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3)))


def _parsed[Id](answer: perennial.Ok[Id] | perennial.Err[Any]) -> Id:
    match answer:
        case perennial.Ok(value=run_id):
            return run_id
        case perennial.Err(error=error):
            raise SystemExit(str(error))


async def _read(app: perennial.AsyncPerennial, kind: str, text: str) -> str:
    match kind:
        case 'double':
            return repr(await app.state(double.ref(_parsed(perennial.TaskRunId.parse(text)))))
        case 'steps':
            return repr(await app.state(steps.ref(_parsed(perennial.WorkflowRunId.parse(text)))))
        case 'pair':
            return repr(await app.state(pair.ref(_parsed(perennial.WorkflowRunId.parse(text)))))
        case _:
            raise SystemExit(f'{kind} is no kind of run')


async def _work(app: perennial.AsyncPerennial) -> list[list[str]]:
    ended: list[list[str]] = []
    for kind, answer in (
        ('double', await app.send(double, 1)), ('steps', await app.start(steps, 2)), ('pair', await app.start(pair, 3)),
    ):
        match answer:
            case perennial.Sent(run=run) | perennial.Started(run=run):
                ended.append([kind, run.id.to_text(), repr(await app.wait(run, max_wait=END_BOUND))])
            case other:
                raise SystemExit(f'{kind}: {other!r}')
    return ended


async def _command(words: list[str]) -> Any:
    async with create_app(None) as app:
        match words:
            case ['work']:
                return await _work(app)
            case ['read', *pairs]:
                return [await _read(app, kind, text) for kind, text in zip(pairs[::2], pairs[1::2], strict=True)]
            case ['send']:
                return repr(await app.send(double, 0))
            case _:
                raise SystemExit(__doc__)


if __name__ == '__main__':
    print(json.dumps(asyncio.run(_command(sys.argv[1:]))), flush=True)
