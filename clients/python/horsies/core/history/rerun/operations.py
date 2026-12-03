"""The values of a rerun command: one recorded request re-executed as a new one.

`Horsies.rerun_task_in` and `Horsies.rerun_task_in_async` run the rerun in the
caller's transaction (`horsies.core.send_in.rerun_flow`). The core builds the
statements and decides the answer:

1. The first statement reads the source in one snapshot
   (`horsies_rerun_in_read`): the write fence, the installation check, the
   class check of the new request, the published detail reader and the
   absence reason. A live source is a refusal (a live task is retried by its
   own lifecycle, never rerun), and an absence carries the reason of
   `horsies_task_absence_reason`. Eligibility precedes input: workflow backing
   tasks and completed sources are refused before any envelope is touched.
   The input is rebuilt from the stored envelope, with the digest verified
   before parse. Every non-INLINE disposition is `RerunInputUnavailable`.
2. The second statement writes the new task (`horsies_rerun_in`), or the
   recorded refusal of the source (`horsies_rerun_in_refusal`).

The new row is written by the provenance table: replayed fields from the
source row or its carried envelope, the latest start time (`good_until`) as
the caller's explicit choice, policy resolved at enqueue, identity and
lifecycle state fresh, the lineage pair atomic. A keyed rerun claims its key
inside the write. Because the fingerprint covers rerun lineage, a key that the
source request still reserves conflicts by contract and never aliases its
rerun.

The rerun checks the stored retry list of the source against the declared
custom codes of the calling app (`Horsies.registered_task_codes()`). A
built-in code passes. A custom code passes when the app registers the task
and the task declares the code. Otherwise the rerun returns
`RerunInRetryCodeNotDeclared` or `RerunInTaskNotRegistered` and writes
nothing.

The new task stores the trace carrier of the caller's current context when the
app traces.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from uuid import UUID

from horsies.core.types.result import Err, Ok

from ..ddl.tables import FOREVER_CLASS_KEY
from ..periods import parse_retention_period, period_class_key
from ..identity.keys import validate_reservation_window


@dataclass(frozen=True, slots=True)
class RerunCommand:
    """One rerun command. ``good_until``, the latest start time of the new
    task, is explicit: a value or the explicit no-limit choice, never a
    silent default."""

    source_task_id: UUID
    good_until: datetime | None
    idempotency_key: str | None = None


@dataclass(frozen=True, slots=True)
class RerunEnqueuePolicy:
    """The NEW request's enqueue-time policy snapshot, supplied by the
    caller because policy lives in configuration, not in this module.

    ``retention`` is a finite period in whole days, or ``None`` to keep the
    record forever. The class is the one the period stands for.
    """

    retention: timedelta | None
    retain_rerun_input: bool
    reservation_window: timedelta
    retention_class_key: str = field(init=False)
    """The class key the new request is stamped with, from ``retention``."""

    def __post_init__(self) -> None:
        match self.retention:
            case None:
                class_key = FOREVER_CLASS_KEY
            case period:
                match parse_retention_period(period):
                    case Err(err_value=refused):
                        raise ValueError(f'rerun retention: {refused.reason}')
                    case Ok(ok_value=days):
                        class_key = period_class_key(days)
        validate_reservation_window(self.reservation_window)
        object.__setattr__(self, 'retention_class_key', class_key)


class NotEligibleReason(Enum):
    COMPLETED_SOURCE = 'COMPLETED_SOURCE'
    NOT_A_PLAIN_TASK = 'NOT_A_PLAIN_TASK'
