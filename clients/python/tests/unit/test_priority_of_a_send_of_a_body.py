"""The priority in the request of a send that a durable body makes: only the one that the call names. The core gives a
send with none the priority of the queue that the run goes to."""

from __future__ import annotations

import json
from datetime import timedelta
from types import SimpleNamespace
from typing import cast

import pytest

import perennial
import perennial._core as _core
from perennial.core.durable import DurableContextEngine
from tests.task_support import WEEK, shared_task

USUAL = perennial.Queue('send_priority_usual', priority=10)
BULK = perennial.Queue('send_priority_bulk', priority=90)
KEY = perennial.Once('send_priority_key', keep=timedelta(hours=1))


@shared_task('send_priority_work', retention=WEEK, queue=USUAL)
async def work(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(number)


def _engine() -> DurableContextEngine:
    """The engine of a body whose core context gives the origin of the run only."""
    origin = {'kind': 'SENT_BY_CALLER'}
    context = SimpleNamespace(origin=origin, root_origin=origin)
    # SAFETY: the encoder of a send reads no other member of the core context.
    return DurableContextEngine(cast('_core.CoreDurableContext', context), 'send_priority_flow')


@pytest.mark.parametrize('key', [None, KEY], ids=['send', 'send_keyed'])
@pytest.mark.parametrize(
    ('queue', 'priority', 'sent'),
    [
        pytest.param(None, None, None, id='the_queue_of_the_task'),
        pytest.param(BULK, None, None, id='the_queue_that_the_call_names'),
        pytest.param(BULK, 40, 40, id='the_priority_that_the_call_names'),
    ],
)
def test_a_send_holds_the_priority_that_the_call_names_and_no_other(
    key: perennial.Once | None, queue: perennial.Queue | None, priority: int | None, sent: int | None
) -> None:
    request = _engine().encode_send(work, 1, key, None, None, priority, None, queue)
    assert not isinstance(request, perennial.InvalidCall), request
    meta, _ = request
    assert json.loads(meta).get('priority_override') == sent
