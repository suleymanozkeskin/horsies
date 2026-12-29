# clients/python/examples/acme/workflows/__init__.py
"""Acme Clothing's workflows.

Ten are graphs: the input decides the shape. `returns_review` and
`fraud_review` are durable functions: each can stop and wait for a person.
"""

from __future__ import annotations

from datetime import timedelta
from enum import Enum
from typing import Final

from perennial import PublishedValue

WORKFLOW_DEADLINE: Final[timedelta] = timedelta(hours=1)
"""The deadline of a run of each Acme workflow."""


class ReviewStage(Enum):
    """Whether a review run waits for the decision of a person."""

    WAITING_FOR_PERSON = 'waiting_for_person'
    DECIDED = 'decided'


REVIEW_STAGE: Final[PublishedValue[ReviewStage]] = PublishedValue(
    'review_stage', ReviewStage,
)
"""Published by a review run when it starts to wait, and after the decision."""
