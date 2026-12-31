"""`app.history` of a run whose end request lost its reason: the value codec of the app no longer has the key of the run.
The event says that its reason is erased, and every other fact of the history stays readable."""

from __future__ import annotations

from datetime import datetime, timedelta

import perennial
import pytest


@perennial.durable_function(
    'erased_reason_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=perennial.Queue('erased_reason_q', priority=50),
    deadline=perennial.RunDeadline.NO_DEADLINE,
)
async def _waits(ctx: perennial.AsyncWorkflowContext, tag: str) -> perennial.WorkflowResult[str]:
    await ctx.wait(perennial.EndRequest.arrival(), until=timedelta(days=1))
    return perennial.Ok(tag)


_DEFINITIONS = perennial.Definitions(workflows=(_waits,))


class _ForgetfulCodec(perennial.ValueCodec):
    """Turns each byte over. `key_is_gone`: the key of every value is destroyed."""

    def __init__(self) -> None:
        self.key_is_gone = False

    def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
        _ = context
        return bytes(byte ^ 0xFF for byte in data)

    def decode(self, data: bytes, context: perennial.CodecContext) -> bytes | None:
        _ = context
        return None if self.key_is_gone else bytes(byte ^ 0xFF for byte in data)


async def _kinds_and_end_request(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef
) -> tuple[list[str], datetime, str | perennial.EndRequestReasonErased]:
    """The kind of each event of the history, and the window and the reason of its one end request."""
    history = await app.history(run, page_size=100)
    assert isinstance(history, perennial.Found), history
    events = [event for _, event in history.value.items]
    (request,) = [event for event in events if isinstance(event, perennial.EndRequestedEvent)]
    return [type(event).__name__ for event in events], request.window_ends_at, request.reason


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_history_says_that_the_reason_of_an_end_request_is_erased_and_stays_readable(db_url: str) -> None:
    runtime = await perennial.TestRuntime.create(_DEFINITIONS, url=db_url)
    assert isinstance(runtime, perennial.Ok), runtime
    async with runtime.value:
        codec = _ForgetfulCodec()
        created = perennial.AsyncPerennial.create(_DEFINITIONS, database=perennial.Database(url=db_url), value_codec=codec)
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            started = await app.start(_waits, 'a')
            assert isinstance(started, perennial.Started), started
            requested = await app.request_end(started.run, window=timedelta(hours=1), reason='wind down')
            assert isinstance(requested, perennial.EndRequestRecorded), requested

            kinds, window_ends_at, reason = await _kinds_and_end_request(app, started.run)
            assert (window_ends_at, reason) == (requested.window_ends_at, 'wind down')

            codec.key_is_gone = True
            assert await _kinds_and_end_request(app, started.run) == (
                kinds,
                requested.window_ends_at,
                perennial.EndRequestReasonErased(),
            )
