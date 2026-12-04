"""The tolerance of a node validates into one class per case.

The core writes ``{"kind": "none"}``, ``{"kind": "all"}`` and
``{"kind": "only", "dependency_indices": [...]}``. A boolean is no longer a
valid value.
"""

from __future__ import annotations

from typing import Final

import pytest
from pydantic import TypeAdapter, ValidationError

from horsies.monitoring import (
    NodeAllowFailed,
    NodeAllowFailedAll,
    NodeAllowFailedNone,
    NodeAllowFailedOnly,
)

pytestmark = [pytest.mark.unit]

_TOLERANCE: Final = TypeAdapter[NodeAllowFailed](NodeAllowFailed)


def test_none_validates_into_the_none_class() -> None:
    assert _TOLERANCE.validate_python({'kind': 'none'}) == NodeAllowFailedNone()


def test_all_validates_into_the_all_class() -> None:
    assert _TOLERANCE.validate_python({'kind': 'all'}) == NodeAllowFailedAll()


def test_only_validates_into_the_only_class_with_its_indices() -> None:
    value = _TOLERANCE.validate_python({'kind': 'only', 'dependency_indices': [0, 2]})

    assert value == NodeAllowFailedOnly(dependency_indices=[0, 2])


def test_only_without_indices_is_refused() -> None:
    with pytest.raises(ValidationError):
        _TOLERANCE.validate_python({'kind': 'only'})


@pytest.mark.parametrize('boolean', [True, False])
def test_a_boolean_is_refused(boolean: bool) -> None:
    with pytest.raises(ValidationError):
        _TOLERANCE.validate_python(boolean)


def test_each_case_is_frozen() -> None:
    value = NodeAllowFailedOnly(dependency_indices=[1])

    with pytest.raises(ValidationError):
        value.kind = 'only'
