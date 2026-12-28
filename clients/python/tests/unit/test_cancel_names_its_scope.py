"""A cancel names what happens to the running work. A call that leaves it out, which only code with no type check can
make, is a named defect before anything is sent: the client never takes a default for it."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import cast

import pytest

import perennial
from tests.wire_answer_calls import FLOW_RUN, GRAPH_RUN, TASK_RUN, CoreStandIn, Surface, outcome_of, surface_over
from tests.wire_answer_samples import WireReplyBytes

_NEVER_READ = CoreStandIn(True, WireReplyBytes(b'the client must not send this call', b''))


def _app_cancel(surface: Surface) -> object:
    return surface.app.cancel


def _no_wait_cancel(surface: Surface) -> object:
    return surface.no_wait.cancel


@pytest.mark.parametrize('cancel_of', [_app_cancel, _no_wait_cancel])
@pytest.mark.parametrize(
    ('run', 'missing'), [(TASK_RUN, 'scope'), (FLOW_RUN, 'running_steps'), (GRAPH_RUN, 'running_steps')]
)
def test_a_cancel_that_does_not_name_what_happens_to_the_running_work_is_a_defect(
    cancel_of: Callable[[Surface], object], run: perennial.AnyRunRef, missing: str
) -> None:
    # SAFETY: the call of a program with no type check: it leaves out an argument that every overload needs
    cancel = cast('Callable[..., Awaitable[object]]', cancel_of(surface_over(_NEVER_READ)))
    with pytest.raises(perennial.PerennialDefect, match=f'must name its `{missing}`'):
        outcome_of(cancel(run, reason='r'))
