"""The two forms of a run deadline on a definition, and what a definition and a start refuse at run time.

The type checker refuses the same values: `spec/tests/python/negative_cases.py`, P72 to P75."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

import perennial
from perennial._definitions import _NOT_SET  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
from perennial.core.wire_sends import start_deadline

LENGTH = timedelta(hours=1)


def test_the_two_forms_are_two_values() -> None:
    assert perennial.RunDeadline.after(LENGTH) == perennial.RunDeadline.after(LENGTH)
    assert perennial.RunDeadline.after(LENGTH) != perennial.RunDeadline.after(2 * LENGTH)
    assert perennial.RunDeadline.after(LENGTH) != perennial.RunDeadline.NO_DEADLINE


@pytest.mark.parametrize('decorator', [perennial.durable_function, perennial.graph])
@pytest.mark.parametrize('deadline', [None, LENGTH, 3600])
def test_a_definition_refuses_a_deadline_with_no_name(decorator: Any, deadline: object) -> None:  # SAFETY: the test gives values that the type of the decorator refuses
    options = {'check_inputs': (1,)} if decorator is perennial.graph else {}
    with pytest.raises(perennial.PerennialDefect, match=r'RunDeadline\.after\(length\) or RunDeadline\.NO_DEADLINE'):
        decorator('refused', version=1, execution=perennial.Execution.SHARED, deadline=deadline, **options)


def test_a_start_with_no_deadline_option_has_the_deadline_of_its_version() -> None:
    assert start_deadline('start', _NOT_SET) is None
    assert start_deadline('start', LENGTH) == LENGTH


@pytest.mark.parametrize('deadline', [None, perennial.RunDeadline.NO_DEADLINE, perennial.RunDeadline.after(LENGTH)])
def test_a_start_refuses_a_deadline_that_is_no_length(deadline: Any) -> None:  # SAFETY: the test gives values that the type of a start refuses
    with pytest.raises(perennial.PerennialDefect):
        start_deadline('start', deadline)
