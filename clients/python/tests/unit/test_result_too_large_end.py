"""A body that returns a value over the stored value bound ends `RESULT_TOO_LARGE`."""

from __future__ import annotations

from typing import Any, cast

import horsies
from horsies.core.compile import _encode_task_result  # pyright: ignore[reportPrivateUsage]

_OVER_BOUND = ['x' * (1024 * 1024)] * 512


def test_a_return_value_over_the_bound_ends_result_too_large() -> None:
    end = cast('dict[str, Any]', _encode_task_result(horsies.Ok(_OVER_BOUND), list[str]))
    assert 'RESULT_TOO_LARGE' in repr(end), end
