"""A body that returns a value over the stored value bound ends `RESULT_TOO_LARGE`."""

from __future__ import annotations

from typing import Any, cast

import perennial
from perennial.core.codec import WalkWork
from perennial.core.compile import _task_result_in_pieces  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins the end of a task body, which has no public name
from perennial.core.pieces import at_once

_OVER_BOUND = ['x' * (1024 * 1024)] * 512


def test_a_return_value_over_the_bound_ends_result_too_large() -> None:
    # SAFETY: the end of a body is a mapping for the bridge, with values of several types
    end = cast('dict[str, Any]', at_once(_task_result_in_pieces(perennial.Ok(_OVER_BOUND), list[str], WalkWork(limit=None)), None))
    assert 'RESULT_TOO_LARGE' in repr(end), end
